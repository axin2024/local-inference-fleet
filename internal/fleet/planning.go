package fleet

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type PlanInput struct {
	Pool           string    `json:"pool"`
	Revision       uint64    `json:"pool_revision"`
	From           time.Time `json:"from"`
	Until          time.Time `json:"until"`
	Baseline       int       `json:"fixed_replicas"`
	ElasticMaximum int       `json:"elastic_maximum"`
}

type PlanSample struct {
	Reservation  string `json:"reservation_id"`
	Class        string `json:"service_class"`
	Priority     string `json:"priority"`
	ArrivalMS    int    `json:"arrival_ms"`
	QueueLimitMS int    `json:"max_queue_ms"`
	TargetTTFTMS int    `json:"target_ttft_ms"`
	Prompt       int    `json:"input_tokens"`
	Output       int    `json:"output_tokens"`
	FirstMS      *int   `json:"recorded_ttft_ms"`
	Charge       *int64 `json:"recorded_charge_micros"`
	State        string `json:"recorded_state"`
	Estimation   string `json:"service_time_source"`
	PrefillMS    int    `json:"prefill_ms"`
	ExecutionMS  int    `json:"execution_ms"`
	CancelledMS  *int   `json:"client_cancel_ms"`
}

type PlanOutcome struct {
	Reservation string `json:"reservation_id"`
	State       string `json:"state"`
	QueueMS     *int   `json:"queue_ms"`
	FirstMS     *int   `json:"ttft_ms"`
}

type PlanChange struct {
	AtMS     int    `json:"at_ms"`
	Action   string `json:"action"`
	Replicas int    `json:"replicas"`
}

type PlanRun struct {
	Maximum   int           `json:"maximum_replicas"`
	PeakReady int           `json:"peak_ready_replicas"`
	Completed int           `json:"completed"`
	Expired   int           `json:"queue_timeouts"`
	Cancelled int           `json:"cancelled"`
	MissedSLO int           `json:"missed_ttft_slo"`
	P95MS     *int          `json:"ttft_p95_ms"`
	Changes   []PlanChange  `json:"actions"`
	Requests  []PlanOutcome `json:"requests"`
}

type CapacityPlan struct {
	Mode    string          `json:"mode"`
	Input   PlanInput       `json:"input"`
	Pool    CapacityPool    `json:"pool"`
	Profile CapacityProfile `json:"profile"`
	Digest  string          `json:"trace_sha256"`
	Samples []PlanSample    `json:"samples"`
	Fixed   PlanRun         `json:"fixed"`
	Elastic PlanRun         `json:"elastic"`
}

// PlanCapacity replays service times independently of live dispatch and never starts a replica.
func (s *Store) PlanCapacity(ctx context.Context, i Identity, input PlanInput) (CapacityPlan, error) {
	if !i.Can("operator") {
		return CapacityPlan{}, ErrDenied
	}
	if !warehouse.ValidID(input.Pool) || input.From.IsZero() || !input.Until.After(input.From) ||
		input.Until.Sub(input.From) > 30*time.Minute || input.Baseline < 1 || input.ElasticMaximum < input.Baseline {
		return CapacityPlan{}, fmt.Errorf("%w: supply a pool, a time window up to 30 minutes and valid replica limits", ErrInvalid)
	}
	pool, err := fetchPool(ctx, s.db, i.Tenant, input.Pool, input.Revision)
	if err != nil {
		return CapacityPlan{}, err
	}
	if input.ElasticMaximum > len(pool.Nodes) {
		return CapacityPlan{}, fmt.Errorf("%w: maximum exceeds the pool's configured nodes", ErrInvalid)
	}
	profile := CapacityProfile{Pack: pool.Pack, Engine: pool.Engine, Source: "estimated", Slots: 1}
	if pool.Profile != "" {
		profile, err = fetchProfile(ctx, s.db, i.Tenant, pool.Profile)
		if err != nil {
			return CapacityPlan{}, err
		}
	}
	input.Revision = pool.Revision
	plan := CapacityPlan{Mode: "single-pool-replay", Input: input, Pool: pool, Profile: profile}
	plan.Samples, err = s.planSamples(ctx, i.Tenant, input, pool.Pack, profile)
	if err != nil {
		return CapacityPlan{}, err
	}
	frozen, err := document(plan.Samples)
	if err != nil {
		return CapacityPlan{}, err
	}
	plan.Digest = fmt.Sprintf("%x", sha256.Sum256([]byte(frozen)))
	plan.Fixed = replayCapacity(plan.Samples, pool, profile, input.Baseline, input.Baseline)
	plan.Elastic = replayCapacity(plan.Samples, pool, profile, input.Baseline, input.ElasticMaximum)
	return plan, nil
}

func (s *Store) planSamples(ctx context.Context, tenant string, input PlanInput, pack string, profile CapacityProfile) ([]PlanSample, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.id,r.service_class,v.specification,r.created_at,r.switch_after,r.input_tokens,r.output_tokens,
		r.state,r.released_at,q.state,q.pack,q.error_kind,q.enqueued_at,q.bound_at,q.ended_at,q.first_token_ms,
		u.prompt_tokens,u.generated_tokens,u.charge_micros FROM inference_reservations r
		JOIN service_class_versions v ON (v.tenant,v.service_class,v.revision)=(r.tenant,r.service_class,r.class_revision)
		LEFT JOIN inference_requests q ON (q.tenant,q.id)=(r.tenant,r.request_id)
		LEFT JOIN capacity_usage u ON (u.tenant,u.reservation)=(r.tenant,r.id)
		WHERE r.tenant=? AND r.pool=? AND r.created_at>=? AND r.created_at<?
		AND r.state IN ('released','rejected','expired','cancelled') ORDER BY r.created_at,r.id LIMIT 1001`,
		tenant, input.Pool, input.From.UTC(), input.Until.UTC())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	samples := []PlanSample{}
	for rows.Next() {
		if len(samples) == 1000 {
			return nil, fmt.Errorf("%w: narrow the historical window to 1000 terminal reservations", ErrInvalid)
		}
		var sample PlanSample
		var spec []byte
		var created, queueUntil time.Time
		var released, enqueued, bound, end sql.NullTime
		var state, effectivePack, failure sql.NullString
		var engineTTFT, prompt, generated sql.NullInt64
		if err := rows.Scan(&sample.Reservation, &sample.Class, &spec, &created, &queueUntil, &sample.Prompt, &sample.Output,
			&sample.State, &released, &state, &effectivePack, &failure, &enqueued, &bound, &end, &engineTTFT,
			&prompt, &generated, &sample.Charge); err != nil {
			return nil, err
		}
		var class ServiceClass
		if err := json.Unmarshal(spec, &class); err != nil {
			return nil, err
		}
		sample.Priority, sample.TargetTTFTMS = class.Priority, class.TTFTMS
		arrival := created
		if enqueued.Valid {
			arrival = enqueued.Time
		}
		sample.ArrivalMS, sample.QueueLimitMS = int(arrival.Sub(input.From).Milliseconds()), max(1, int(queueUntil.Sub(arrival).Milliseconds()))
		if state.Valid {
			sample.State = state.String
		}
		if bound.Valid && engineTTFT.Valid {
			first := max(0, int(bound.Time.Sub(arrival).Milliseconds())) + int(engineTTFT.Int64)
			sample.FirstMS = &first
		}
		if released.Valid && (sample.State == "cancelled" && !enqueued.Valid || failure.String == "client-disconnected") {
			cancel := max(0, int(released.Time.Sub(arrival).Milliseconds()))
			sample.CancelledMS = &cancel
		}
		if effectivePack.String == pack && state.String == "completed" && bound.Valid && end.Valid && engineTTFT.Valid {
			sample.PrefillMS = max(1, int(engineTTFT.Int64))
			sample.ExecutionMS = max(sample.PrefillMS, int(end.Time.Sub(bound.Time).Milliseconds()))
			sample.Estimation = "recorded-execution"
			if prompt.Valid {
				sample.Prompt = int(prompt.Int64)
			}
			if generated.Valid {
				sample.Output = int(generated.Int64)
			}
		} else {
			sample.Estimation = "conservative-estimate"
			prefillRate, decodeRate := 24.0, 4.0
			if profile.Source == "measured" {
				sample.Estimation = "measured-profile-estimate"
				prefillRate, decodeRate = *profile.PrefillTPS, *profile.DecodeTPS
			}
			sample.PrefillMS = int(min(180000, math.Ceil(1000*float64(sample.Prompt)/prefillRate)))
			decodeMS := int(min(180000, math.Ceil(1000*float64(sample.Output)/decodeRate)))
			sample.ExecutionMS = max(1, sample.PrefillMS+decodeMS)
		}
		samples = append(samples, sample)
	}
	slices.SortStableFunc(samples, func(a, b PlanSample) int { return cmp.Compare(a.ArrivalMS, b.ArrivalMS) })
	return samples, rows.Err()
}

type replayReplica struct {
	ready int
	slots []int
}

func replayCapacity(samples []PlanSample, pool CapacityPool, profile CapacityProfile, minimum, maximum int) PlanRun {
	run := PlanRun{Maximum: maximum, PeakReady: minimum, Changes: []PlanChange{}, Requests: make([]PlanOutcome, len(samples))}
	replicas := make([]replayReplica, 0, maximum)
	for range minimum {
		replicas = append(replicas, replayReplica{slots: make([]int, pool.Slots)})
	}
	cold := 30000
	if profile.ColdMS != nil {
		cold = *profile.ColdMS
	}
	nextArrival, nextWindow, cooldown, overloaded, idle := 0, pool.WindowMS, 0, 0, 0
	var waiting []int
	var latencies []int
	for now := 0; nextArrival < len(samples) || len(waiting) > 0; {
		for nextArrival < len(samples) && samples[nextArrival].ArrivalMS <= now {
			waiting = append(waiting, nextArrival)
			nextArrival++
		}
		slices.SortStableFunc(waiting, func(a, b int) int {
			return cmp.Compare(priorityRank(samples[b].Priority), priorityRank(samples[a].Priority))
		})
		remaining := waiting[:0]
		for _, index := range waiting {
			sample := samples[index]
			outcome := PlanOutcome{Reservation: sample.Reservation}
			wait := now - sample.ArrivalMS
			switch {
			case sample.CancelledMS != nil && wait >= *sample.CancelledMS:
				outcome.State = "cancelled-before-dispatch"
				run.Cancelled++
			case wait >= sample.QueueLimitMS:
				outcome.State = "queue-timeout"
				run.Expired++
			default:
				slot := replaySlot(replicas, now)
				if slot == nil {
					remaining = append(remaining, index)
					continue
				}
				outcome.QueueMS = &wait
				finish := now + sample.ExecutionMS
				first := wait + sample.PrefillMS
				if sample.CancelledMS != nil && sample.ArrivalMS+*sample.CancelledMS < finish {
					finish = sample.ArrivalMS + *sample.CancelledMS
					outcome.State = "cancelled-in-execution"
					run.Cancelled++
				} else {
					outcome.State = "completed"
					run.Completed++
					latencies = append(latencies, first)
					if first > sample.TargetTTFTMS {
						run.MissedSLO++
					}
				}
				if sample.ArrivalMS+first <= finish {
					outcome.FirstMS = &first
				}
				*slot = finish
			}
			run.Requests[index] = outcome
		}
		waiting = remaining
		ready, busy := 0, 0
		for _, replica := range replicas {
			if replica.ready <= now {
				ready++
			}
			for _, finish := range replica.slots {
				if finish > now {
					busy++
				}
			}
		}
		run.PeakReady = max(run.PeakReady, ready)
		if now == nextWindow {
			nextWindow += pool.WindowMS
			if len(waiting) > 0 {
				overloaded, idle = overloaded+1, 0
			} else if busy == 0 {
				overloaded, idle = 0, idle+1
			} else {
				overloaded, idle = 0, 0
			}
			if now >= cooldown && ready == len(replicas) {
				action := ""
				if overloaded >= 2 && len(replicas) < maximum {
					replicas = append(replicas, replayReplica{ready: now + cold, slots: make([]int, pool.Slots)})
					action = "expand"
				} else if idle >= 2 && len(replicas) > minimum {
					replicas = replicas[:len(replicas)-1]
					action = "drain"
				}
				if action != "" {
					run.Changes = append(run.Changes, PlanChange{AtMS: now, Action: action, Replicas: len(replicas)})
					cooldown, overloaded, idle = now+pool.CooldownMS, 0, 0
				}
			}
		}
		next := nextWindow
		if nextArrival < len(samples) {
			next = min(next, samples[nextArrival].ArrivalMS)
		}
		for _, index := range waiting {
			sample := samples[index]
			next = min(next, sample.ArrivalMS+sample.QueueLimitMS)
			if sample.CancelledMS != nil {
				next = min(next, sample.ArrivalMS+*sample.CancelledMS)
			}
		}
		for _, replica := range replicas {
			if replica.ready > now {
				next = min(next, replica.ready)
			}
			for _, finish := range replica.slots {
				if finish > now {
					next = min(next, finish)
				}
			}
		}
		now = next
	}
	if len(latencies) > 0 {
		slices.Sort(latencies)
		p95 := latencies[(len(latencies)*95+99)/100-1]
		run.P95MS = &p95
	}
	return run
}

func replaySlot(replicas []replayReplica, now int) *int {
	for _, replica := range replicas {
		if replica.ready > now {
			continue
		}
		for index, finish := range replica.slots {
			if finish <= now {
				return &replica.slots[index]
			}
		}
	}
	return nil
}
