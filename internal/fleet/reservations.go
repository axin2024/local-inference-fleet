package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type ReservationInput struct {
	pinnedPool     string
	pinnedRevision uint64
	Class          string    `json:"service_class"`
	Model          string    `json:"model"`
	Task           string    `json:"task,omitempty"`
	InputTokens    int       `json:"input_tokens,omitempty"`
	MaxOutput      int       `json:"max_output_tokens"`
	Deadline       time.Time `json:"deadline"`
	Fallbacks      []string  `json:"allowed_fallbacks"`
	RetryOf        string    `json:"retry_of,omitempty"`
}

type Reservation struct {
	ID             string            `json:"reservation_id"`
	Actor          string            `json:"actor"`
	Class          string            `json:"service_class"`
	ClassRevision  uint64            `json:"service_class_rev"`
	Pool           string            `json:"pool"`
	PoolRevision   uint64            `json:"pool_revision"`
	Model          string            `json:"model"`
	Task           string            `json:"task"`
	InputTokens    int               `json:"input_tokens"`
	OutputTokens   int               `json:"max_output_tokens"`
	State          string            `json:"state"`
	Reason         string            `json:"queue_reason"`
	ActualPool     string            `json:"actual_pool,omitempty"`
	ActualRevision *uint64           `json:"actual_pool_revision,omitempty"`
	Evaluation     string            `json:"evaluation_id,omitempty"`
	RequestID      string            `json:"request_id,omitempty"`
	RetryOf        string            `json:"retry_of,omitempty"`
	SwitchAfter    time.Time         `json:"primary_queue_deadline"`
	Expires        time.Time         `json:"expires_at"`
	Created        time.Time         `json:"created_at"`
	Released       *time.Time        `json:"released_at"`
	MaxFeeMicros   *uint64           `json:"max_fee_micros,omitempty"`
	PrimaryQuote   *uint64           `json:"primary_fee_estimate_micros,omitempty"`
	Usage          *UsageSlice       `json:"usage,omitempty"`
	Queue          *ReservationQueue `json:"queue,omitempty"`
	Replayed       bool              `json:"replayed,omitempty"`
	digest         string
	alternatives   []poolAlternative
}

type poolAlternative struct {
	Pool       string `json:"pool"`
	Revision   uint64 `json:"revision"`
	Evaluation string `json:"evaluation"`
}

type UsageSlice struct {
	Pack      string     `json:"actual_pack"`
	Tariff    Tariff     `json:"tariff"`
	Prompt    *int64     `json:"prompt_tokens"`
	Generated *int64     `json:"generated_tokens"`
	Source    string     `json:"usage_source,omitempty"`
	Charge    *uint64    `json:"charge_micros"`
	Settled   *time.Time `json:"settled_at"`
}

const reservationColumns = `id,actor,input_digest,service_class,class_revision,pool,pool_revision,model,task,input_tokens,
	output_tokens,state,queue_reason,alternatives,COALESCE(actual_pool,''),actual_revision,COALESCE(evaluation,''),
	COALESCE(request_id,''),COALESCE(retry_of,''),switch_after,expires_at,created_at,released_at`

func scanReservation(row scanner) (Reservation, error) {
	var r Reservation
	var options []byte
	err := row.Scan(&r.ID, &r.Actor, &r.digest, &r.Class, &r.ClassRevision, &r.Pool, &r.PoolRevision, &r.Model, &r.Task,
		&r.InputTokens, &r.OutputTokens, &r.State, &r.Reason, &options, &r.ActualPool, &r.ActualRevision,
		&r.Evaluation, &r.RequestID, &r.RetryOf, &r.SwitchAfter, &r.Expires, &r.Created, &r.Released)
	if err != nil {
		return r, missing(err)
	}
	return r, json.Unmarshal(options, &r.alternatives)
}

func reservationBy(ctx context.Context, q rowQueryer, tenant, id string) (Reservation, error) {
	return scanReservation(q.QueryRowContext(ctx, `SELECT `+reservationColumns+` FROM inference_reservations WHERE tenant=? AND id=?`, tenant, id))
}

func lockReservation(ctx context.Context, tx *sql.Tx, tenant, id string) (Reservation, error) {
	return scanReservation(tx.QueryRowContext(ctx, `SELECT `+reservationColumns+` FROM inference_reservations WHERE tenant=? AND id=? FOR UPDATE`, tenant, id))
}

func requestReservation(ctx context.Context, q rowQueryer, tenant, id string) (Reservation, error) {
	return scanReservation(q.QueryRowContext(ctx, `SELECT `+reservationColumns+` FROM inference_reservations WHERE tenant=? AND request_id=?`, tenant, id))
}

func reservationUsage(ctx context.Context, q rowQueryer, tenant, reservation string) (*UsageSlice, error) {
	var u UsageSlice
	err := q.QueryRowContext(ctx, `SELECT actual_pack,tariff_revision,input_rate,output_rate,prompt_tokens,generated_tokens,
		COALESCE(usage_source,''),charge_micros,settled_at FROM capacity_usage WHERE tenant=? AND reservation=?`, tenant, reservation).
		Scan(&u.Pack, &u.Tariff.Revision, &u.Tariff.InputMicros, &u.Tariff.OutputMicros, &u.Prompt, &u.Generated, &u.Source, &u.Charge, &u.Settled)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &u, err
}

func readReservationBudget(ctx context.Context, q rowQueryer, tenant string, r *Reservation) error {
	c, err := fetchClass(ctx, q, tenant, r.Class, r.ClassRevision)
	if err != nil || c.MaxFeeMicros == nil {
		return err
	}
	p, err := fetchPool(ctx, q, tenant, r.Pool, r.PoolRevision)
	if err != nil {
		return err
	}
	estimate := p.Tariff.estimate(r.InputTokens, r.OutputTokens)
	r.MaxFeeMicros, r.PrimaryQuote = c.MaxFeeMicros, &estimate
	return nil
}

func (s *Store) Reservation(ctx context.Context, i Identity, id string) (Reservation, error) {
	if !i.Can("application", "operator") {
		return Reservation{}, ErrDenied
	}
	if !instanceID.MatchString(id) {
		return Reservation{}, ErrMissing
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Reservation, error) {
		value, err := reservationBy(ctx, tx, i.Tenant, id)
		if err != nil {
			return Reservation{}, err
		}
		if err := applicationActorAccess(ctx, tx, i, value.Actor); err != nil {
			return Reservation{}, err
		}
		if err := readReservationBudget(ctx, tx, i.Tenant, &value); err != nil {
			return Reservation{}, err
		}
		if i.Can("operator") && value.RequestID != "" {
			value.Queue, err = reservationQueue(ctx, tx, i.Tenant, value, time.Now().UTC())
			if err != nil {
				return Reservation{}, err
			}
		}
		value.Usage, err = reservationUsage(ctx, tx, i.Tenant, id)
		return value, err
	})
}

func (s *Store) Reserve(ctx context.Context, i Identity, key string, input ReservationInput) (Reservation, error) {
	if !i.Can("application") {
		return Reservation{}, ErrDenied
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Reservation, error) {
		_, quota, err := lockTenant(ctx, tx, i.Tenant)
		if err != nil {
			return Reservation{}, err
		}
		return reserve(ctx, tx, i, quota, key, input)
	})
}

func reserve(ctx context.Context, tx *sql.Tx, i Identity, quota int, key string, input ReservationInput) (Reservation, error) {
	if input.Task == "" {
		input.Task = "chat"
	}
	if input.InputTokens == 0 {
		input.InputTokens = 256
	}
	input.Deadline = input.Deadline.UTC().Truncate(time.Microsecond)
	if !dedupeKey.MatchString(key) || !warehouse.ValidID(input.Class) || !warehouse.ValidID(input.Model) || !warehouse.ValidID(input.Task) ||
		input.InputTokens < 1 || input.InputTokens > 262144 || input.MaxOutput < 1 || input.MaxOutput > 8192 ||
		!unique(input.Fallbacks, 16, warehouse.ValidID) || slices.Contains(input.Fallbacks, input.Model) || input.Deadline.IsZero() ||
		(input.RetryOf != "" && !instanceID.MatchString(input.RetryOf)) {
		return Reservation{}, ErrInvalid
	}
	if input.Fallbacks == nil {
		input.Fallbacks = []string{}
	}
	encoded, err := document(input)
	if err != nil {
		return Reservation{}, err
	}
	digest := warehouse.Digest([]byte(encoded))
	prior, err := scanReservation(tx.QueryRowContext(ctx, `SELECT `+reservationColumns+` FROM inference_reservations
			WHERE tenant=? AND actor=? AND request_key=?`, i.Tenant, i.Actor, key))
	if err == nil {
		if prior.digest != digest {
			return Reservation{}, fmt.Errorf("%w: reservation key reused with different input", ErrConflict)
		}
		prior.Replayed = true
		err = readReservationBudget(ctx, tx, i.Tenant, &prior)
		return prior, err
	}
	if !errors.Is(err, ErrMissing) {
		return Reservation{}, err
	}
	now := time.Now().UTC()
	if remaining := input.Deadline.Sub(now); remaining < 100*time.Millisecond || remaining > 180*time.Second {
		return Reservation{}, fmt.Errorf("%w: deadline must be 100 to 180000 ms in the future", ErrInvalid)
	}
	c, err := fetchClass(ctx, tx, i.Tenant, input.Class, 0)
	if err != nil {
		return Reservation{}, err
	}
	if !c.Enabled || (len(c.Applications) != 0 && !slices.Contains(c.Applications, i.policyActor())) {
		return Reservation{}, ErrMissing
	}
	if input.RetryOf != "" {
		if err := validateReservationRetry(ctx, tx, i, input); err != nil {
			return Reservation{}, err
		}
	}
	expires := input.Deadline
	if c.DeadlineMS != 0 {
		if limit := now.Add(time.Duration(c.DeadlineMS) * time.Millisecond); limit.Before(expires) {
			expires = limit
		}
	}
	pools := make([]CapacityPool, 0, len(c.Pools))
	var primary CapacityPool
	for _, name := range c.Pools {
		if input.pinnedPool != "" && input.pinnedPool != name {
			continue
		}
		pool, err := fetchPool(ctx, tx, i.Tenant, name, input.pinnedRevision)
		if err != nil {
			return Reservation{}, err
		}
		if pool.Domain != c.Domain || input.InputTokens+input.MaxOutput > pool.MaxContext {
			continue
		}
		pools = append(pools, pool)
		if primary.Name == "" && pool.Model == input.Model {
			primary = pool
		}
	}
	if primary.Name == "" {
		return Reservation{}, fmt.Errorf("%w: no primary pool fits the class and context", ErrContext)
	}
	alternatives, err := allowedAlternatives(ctx, tx, i, c, primary, pools, input)
	if err != nil {
		return Reservation{}, err
	}
	var inputHeld, outputHeld int64
	var queued int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(IF(service_class=?,input_tokens,0)),0),
			COALESCE(SUM(IF(service_class=?,output_tokens,0)),0),COALESCE(SUM(state IN ('reserved','queued')),0)
			FROM inference_reservations WHERE tenant=? AND state IN ('reserved','queued','running')`, c.Name, c.Name, i.Tenant).
		Scan(&inputHeld, &outputHeld, &queued); err != nil {
		return Reservation{}, err
	}
	state, reason := "reserved", "awaiting-input"
	if queued >= quota || inputHeld+int64(input.InputTokens) > int64(c.InputBudget) || outputHeld+int64(input.MaxOutput) > int64(c.OutputBudget) {
		state, reason = "rejected", "token-or-queue-budget"
	}
	if c.MaxFeeMicros != nil && primary.Tariff.estimate(input.InputTokens, input.MaxOutput) > *c.MaxFeeMicros {
		state, reason = "rejected", "request-fee-budget"
	}
	raw, err := document(alternatives)
	if err != nil {
		return Reservation{}, err
	}
	id := randomHex(16)
	switchAfter := now.Add(time.Duration(c.QueueMS) * time.Millisecond)
	if switchAfter.After(expires) {
		switchAfter = expires
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO inference_reservations(tenant,id,actor,request_key,input_digest,service_class,
			class_revision,pool,pool_revision,model,task,input_tokens,output_tokens,state,queue_reason,alternatives,switch_after,expires_at,retry_of,released_at)
			VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULLIF(?,''),IF(?='rejected',UTC_TIMESTAMP(6),NULL))`, i.Tenant, id, i.Actor, key, digest,
		c.Name, c.Revision, primary.Name, primary.Revision, input.Model, input.Task, input.InputTokens, input.MaxOutput,
		state, reason, raw, switchAfter, expires, input.RetryOf, state)
	if err != nil {
		return Reservation{}, err
	}
	value, err := reservationBy(ctx, tx, i.Tenant, id)
	if err == nil && c.MaxFeeMicros != nil {
		estimate := primary.Tariff.estimate(input.InputTokens, input.MaxOutput)
		value.MaxFeeMicros, value.PrimaryQuote = c.MaxFeeMicros, &estimate
	}
	return value, err
}

func validateReservationRetry(ctx context.Context, tx *sql.Tx, i Identity, input ReservationInput) error {
	prior, err := lockReservation(ctx, tx, i.Tenant, input.RetryOf)
	if err != nil {
		return err
	}
	if prior.Actor != i.Actor {
		return ErrMissing
	}
	if prior.Class != input.Class || prior.Model != input.Model || prior.Task != input.Task {
		return fmt.Errorf("%w: retry must use the same service class, model and task", ErrInvalid)
	}
	switch prior.State {
	case "cancelled", "expired", "rejected":
		return nil
	case "released":
		r, err := getRequest(ctx, tx, i.Tenant, prior.RequestID)
		if err != nil {
			return err
		}
		if r.State == "failed" || r.State == "partial" || r.State == "cancelled" {
			return nil
		}
	}
	return fmt.Errorf("%w: retry requires a terminal unsuccessful reservation", ErrConflict)
}

func allowedAlternatives(ctx context.Context, tx *sql.Tx, i Identity, c ServiceClass, primary CapacityPool,
	pools []CapacityPool, input ReservationInput) ([]poolAlternative, error) {
	approved := make(map[string]string, len(c.Fallbacks))
	for _, id := range c.Fallbacks {
		value, err := fetchEvaluation(ctx, tx, i.Tenant, id)
		if err != nil {
			return nil, err
		}
		if value.RevokedAt == nil && value.Domain == c.Domain && value.Primary == primary.Pack && value.Task == input.Task &&
			(len(value.Applications) == 0 || slices.Contains(value.Applications, i.policyActor())) {
			approved[value.Alternate] = id
		}
	}
	result := make([]poolAlternative, 0)
	for _, model := range input.Fallbacks {
		matched := false
		for _, p := range pools {
			if id := approved[p.Pack]; p.Model == model && id != "" {
				matched = true
				if c.MaxFeeMicros == nil || p.Tariff.estimate(input.InputTokens, input.MaxOutput) <= *c.MaxFeeMicros {
					result = append(result, poolAlternative{p.Name, p.Revision, id})
				}
			}
		}
		if !matched {
			if i.application == "" {
				return nil, fmt.Errorf("%w: allowed_fallbacks includes %q without a matching approval", ErrInvalid, model)
			}
		}
	}
	return result, nil
}

func (s *Store) AttachReservation(ctx context.Context, i Identity, id string, x Submission) (Request, error) {
	if !i.Can("application") {
		return Request{}, ErrDenied
	}
	if !instanceID.MatchString(id) {
		return Request{}, ErrMissing
	}
	if !warehouse.ValidDigest(x.Digest) || (x.ComparisonHash != "" && !warehouse.ValidDigest(x.ComparisonHash)) ||
		x.Context < 1 || x.MaxTokens < 1 || x.Version != "" {
		return Request{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Request, error) {
		_, quota, err := lockTenant(ctx, tx, i.Tenant)
		if err != nil {
			return Request{}, err
		}
		return attachReservation(ctx, tx, i, quota, id, "reservation:"+id, x)
	})
}

func attachReservation(ctx context.Context, tx *sql.Tx, i Identity, quota int, id, key string, x Submission) (Request, error) {
	r, err := lockReservation(ctx, tx, i.Tenant, id)
	if err != nil {
		return Request{}, err
	}
	if i.Actor != r.Actor {
		return Request{}, ErrMissing
	}
	if r.RequestID != "" {
		prior, err := getRequest(ctx, tx, i.Tenant, r.RequestID)
		if err == nil && prior.inputDigest != x.Digest {
			return Request{}, fmt.Errorf("%w: reservation already used for another prompt", ErrConflict)
		}
		prior.Replayed = true
		return prior, err
	}
	if r.State != "reserved" || !time.Now().Before(r.Expires) {
		return Request{}, fmt.Errorf("%w: reservation is %s or has expired", ErrConflict, r.State)
	}
	if x.Model != r.Model || x.Context > r.InputTokens || x.MaxTokens > r.OutputTokens {
		return Request{}, fmt.Errorf("%w: request exceeds its reserved model or token bounds", ErrInvalid)
	}
	var queued int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM inference_requests WHERE tenant=? AND state='queued' AND deadline>UTC_TIMESTAMP(6)`,
		i.Tenant).Scan(&queued); err != nil {
		return Request{}, err
	}
	if queued >= quota {
		return Request{}, fmt.Errorf("%w: tenant inference queue is full", ErrCapacity)
	}
	pool, err := fetchPool(ctx, tx, i.Tenant, r.Pool, r.PoolRevision)
	if err != nil {
		return Request{}, err
	}
	requestID := randomHex(16)
	_, err = tx.ExecContext(ctx, `INSERT INTO inference_requests(tenant,id,actor,dedupe_key,input_digest,model,requested_version,
			context_tokens,max_tokens,streaming,state,deadline,pack,evaluation_input_digest)
			VALUES(?,?,?,?,?,?,'',?,?,?,'queued',?,?,NULLIF(?,''))`, i.Tenant,
		requestID, i.Actor, key, x.Digest, x.Model, x.Context, x.MaxTokens, x.Streaming, r.Expires, pool.Pack, x.ComparisonHash)
	if err != nil {
		return Request{}, conflict(err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE inference_reservations SET state='queued',queue_reason='primary-queue',request_id=?
			WHERE tenant=? AND id=?`, requestID, i.Tenant, id); err != nil {
		return Request{}, err
	}
	return getRequest(ctx, tx, i.Tenant, requestID)
}

func (s *Store) CancelReservation(ctx context.Context, i Identity, id string) (Reservation, error) {
	if !i.Can("application", "operator") {
		return Reservation{}, ErrDenied
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Reservation, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Reservation{}, err
		}
		if !instanceID.MatchString(id) {
			return Reservation{}, ErrMissing
		}
		r, err := lockReservation(ctx, tx, i.Tenant, id)
		if err != nil {
			return Reservation{}, err
		}
		if err := applicationActorAccess(ctx, tx, i, r.Actor); err != nil {
			return Reservation{}, err
		}
		if r.State == "running" {
			return r, fmt.Errorf("%w: cancel a running stream by closing the connection", ErrConflict)
		}
		if r.State != "reserved" && r.State != "queued" {
			return r, nil
		}
		if r.RequestID != "" {
			if _, err := tx.ExecContext(ctx, `UPDATE inference_requests SET state='cancelled',error_kind='reservation-cancelled',
				generated_tokens=0,prompt_tokens=0,ended_at=UTC_TIMESTAMP(6) WHERE tenant=? AND id=? AND state='queued'`,
				i.Tenant, r.RequestID); err != nil {
				return Reservation{}, err
			}
			if err := settleApplication(ctx, tx, i.Tenant, r.RequestID, Completion{}); err != nil {
				return Reservation{}, err
			}
		}
		if _, err = tx.ExecContext(ctx, `UPDATE inference_reservations SET state='cancelled',queue_reason='cancelled-before-dispatch',
			released_at=UTC_TIMESTAMP(6) WHERE tenant=? AND id=?`, i.Tenant, id); err != nil {
			return Reservation{}, err
		}
		return reservationBy(ctx, tx, i.Tenant, id)
	})
}

func (s *Store) ReapReservations(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `UPDATE inference_reservations SET state='expired',queue_reason='deadline-before-input',
		released_at=UTC_TIMESTAMP(6) WHERE state='reserved' AND expires_at<=UTC_TIMESTAMP(6) ORDER BY expires_at LIMIT 200`)
	return err
}
