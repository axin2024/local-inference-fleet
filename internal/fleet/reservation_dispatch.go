package fleet

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"
)

type CapacityBinding struct {
	Reservation string `json:"reservation_id"`
	Class       uint64 `json:"service_class_rev"`
	Pool        string `json:"pool"`
	Model       string `json:"model"`
	Evaluation  string `json:"evaluation_id,omitempty"`
	Reason      string `json:"queue_reason"`
	Tariff      Tariff `json:"tariff"`
}

type dispatchChoice struct {
	pool       CapacityPool
	evaluation string
	reason     string
	ready      []target
}

func capacityChoices(ctx context.Context, tx *sql.Tx, tenant string, r Reservation, now time.Time) ([]dispatchChoice, error) {
	if now.Before(r.SwitchAfter) {
		primary, err := fetchPool(ctx, tx, tenant, r.Pool, r.PoolRevision)
		if err != nil {
			return nil, err
		}
		return []dispatchChoice{{pool: primary, reason: "primary-ready"}}, nil
	}
	choices := make([]dispatchChoice, 0, len(r.alternatives))
	for _, option := range r.alternatives {
		e, err := fetchEvaluation(ctx, tx, tenant, option.Evaluation)
		if err != nil {
			return nil, err
		}
		if e.RevokedAt != nil {
			continue
		}
		pool, err := fetchPool(ctx, tx, tenant, option.Pool, option.Revision)
		if err != nil {
			return nil, err
		}
		choices = append(choices, dispatchChoice{pool: pool, evaluation: option.Evaluation, reason: "approved-primary-queue-timeout"})
	}
	if len(choices) == 0 {
		return nil, fmt.Errorf("%w: primary queue window expired without an approved substitute", ErrAdmissionDeadline)
	}
	return choices, nil
}

func priorityRank(priority string) int {
	switch priority {
	case "interactive":
		return 2
	case "batch":
		return 1
	default:
		return 0
	}
}

func higherPriorityPending(ctx context.Context, tx *sql.Tx, tenant string, request Request, r Reservation, now time.Time) (bool, error) {
	c, err := fetchClass(ctx, tx, tenant, r.Class, r.ClassRevision)
	if err != nil {
		return false, err
	}
	rank := priorityRank(c.Priority)
	var earlier bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM inference_reservations w
		JOIN inference_requests q ON (q.tenant,q.id)=(w.tenant,w.request_id)
		JOIN service_class_versions v ON (v.tenant,v.service_class,v.revision)=(w.tenant,w.service_class,w.class_revision)
		WHERE w.tenant=? AND w.pool=? AND w.state='queued' AND w.switch_after>? AND w.expires_at>? AND w.id<>?
		AND (CASE JSON_UNQUOTE(JSON_EXTRACT(v.specification,'$.priority')) WHEN 'interactive' THEN 2 WHEN 'batch' THEN 1 ELSE 0 END > ?
		OR (CASE JSON_UNQUOTE(JSON_EXTRACT(v.specification,'$.priority')) WHEN 'interactive' THEN 2 WHEN 'batch' THEN 1 ELSE 0 END = ?
		AND (q.enqueued_at<? OR (q.enqueued_at=? AND q.id<?)))))`, tenant, r.Pool, now, now, r.ID, rank, rank,
		request.Enqueued, request.Enqueued, request.ID).Scan(&earlier)
	return earlier, err
}

func reservationTargets(ctx context.Context, tx *sql.Tx, tenant string, value Request, r Reservation, now time.Time) ([]dispatchChoice, error) {
	choices, err := capacityChoices(ctx, tx, tenant, r, now)
	if err != nil {
		return nil, err
	}
	if now.Before(r.SwitchAfter) {
		blocked, err := higherPriorityPending(ctx, tx, tenant, value, r, now)
		if err != nil {
			return nil, err
		}
		if blocked {
			return nil, fmt.Errorf("%w: older or higher-priority input is waiting", ErrCapacity)
		}
	}
	for n := range choices {
		choice := &choices[n]
		ready, err := readyTargets(ctx, tx, tenant, choice.pool.Pack, value.ID, choice.pool.Name)
		if err != nil {
			return nil, err
		}
		choice.ready = slices.DeleteFunc(ready, func(t target) bool {
			return !slices.Contains(choice.pool.Nodes, t.Node) || (t.Execution == "cpu" && !choice.pool.AllowCPU)
		})
	}
	return choices, nil
}

func commitCapacityBinding(ctx context.Context, tx *sql.Tx, tenant string, r Reservation, choice dispatchChoice) (*CapacityBinding, error) {
	p := choice.pool
	if err := takeFairGrant(ctx, tx, tenant, time.Now().UTC()); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE inference_reservations SET state='running',queue_reason=?,actual_pool=?,actual_revision=?,
		evaluation=NULLIF(?,'') WHERE tenant=? AND id=?`, choice.reason, p.Name, p.Revision, choice.evaluation, tenant, r.ID); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO capacity_usage(tenant,reservation,actual_pack,tariff_revision,input_rate,output_rate)
		VALUES(?,?,?,?,?,?)`, tenant, r.ID, p.Pack, p.Tariff.Revision, p.Tariff.InputMicros, p.Tariff.OutputMicros); err != nil {
		return nil, err
	}
	return &CapacityBinding{r.ID, r.ClassRevision, p.Name, p.Model, choice.evaluation, choice.reason, p.Tariff}, nil
}

func settleReservation(ctx context.Context, tx *sql.Tx, tenant string, value Request, done Completion) error {
	r, err := requestReservation(ctx, tx, tenant, value.ID)
	if errors.Is(err, ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	state, reason := "released", r.Reason
	if r.State == "queued" {
		state, reason = "rejected", done.Failure
		if done.State == "cancelled" {
			state = "cancelled"
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE inference_reservations SET state=?,queue_reason=?,released_at=UTC_TIMESTAMP(6)
		WHERE tenant=? AND id=?`, state, reason, tenant, r.ID); err != nil {
		return err
	}
	if r.State != "running" {
		return nil
	}
	c, err := fetchClass(ctx, tx, tenant, r.Class, r.ClassRevision)
	if err != nil {
		return err
	}
	source := done.UsageSource
	if source == "" {
		source = "unreported"
		if done.Prompt != nil && done.Generated != nil {
			source = "engine"
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE capacity_usage SET prompt_tokens=?,generated_tokens=?,usage_source=?,
		charge_micros=IF(? IS NULL OR ? IS NULL,NULL,
			LEAST((?*input_rate+?*output_rate+999999) DIV 1000000,COALESCE(?,18446744073709551615))),settled_at=UTC_TIMESTAMP(6)
		WHERE tenant=? AND reservation=? AND settled_at IS NULL`, done.Prompt, done.Generated, source,
		done.Prompt, done.Generated, done.Prompt, done.Generated, c.MaxFeeMicros, tenant, r.ID)
	return oneChange(result, err)
}
