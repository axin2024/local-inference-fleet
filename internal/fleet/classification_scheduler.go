package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
)

type BatchPolicy struct {
	OnlineReserved int  `json:"online_reserved"`
	Concurrency    int  `json:"batch_concurrency"`
	BorrowIdle     bool `json:"borrow_idle"`
}

func (s *Store) SetBatchPolicy(ctx context.Context, i Identity, name string, p BatchPolicy) (BatchPolicy, error) {
	if !i.Can("admin") {
		return p, ErrDenied
	}
	return transaction(ctx, s, func(tx *sql.Tx) (BatchPolicy, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return p, err
		}
		pool, err := fetchPool(ctx, tx, i.Tenant, name, 0)
		if err != nil {
			return p, err
		}
		slots := pool.Slots * pool.Max
		if p.OnlineReserved < 0 || p.Concurrency < 0 || p.OnlineReserved > slots || p.Concurrency > slots {
			return p, ErrInvalid
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO classification_pool_policy(tenant,pool,online_reserved,batch_concurrency,borrow_idle)
            VALUES(?,?,?,?,?) AS new ON DUPLICATE KEY UPDATE online_reserved=new.online_reserved,batch_concurrency=new.batch_concurrency,borrow_idle=new.borrow_idle`, i.Tenant, name, p.OnlineReserved, p.Concurrency, p.BorrowIdle)
		return p, err
	})
}

type ClassificationClaim struct {
	requestKey               string
	Job                      string
	Line, Attempt, MaxTokens int
	Key, Input, Instruction  string
	Labels                   []string
	Pool                     CapacityPool
}

func (c ClassificationClaim) RequestKey() string {
	return c.requestKey
}

type classificationSpec struct {
	state     string
	pool      CapacityPool
	labels    []string
	maxTokens int
}

func classificationSpecFor(ctx context.Context, tx *sql.Tx, i Identity, job string) (classificationSpec, error) {
	var j classificationSpec
	app, err := classificationAccess(ctx, tx, i)
	if err != nil {
		return j, err
	}
	var name string
	var revision uint64
	var labels []byte
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT j.state,j.pool,j.pool_revision,j.labels,j.max_output_tokens,k.revoked_at IS NULL AND k.expires_at>UTC_TIMESTAMP(6)
        FROM classification_jobs j JOIN fleet_app_keys k ON (k.tenant,k.app,k.id)=(j.tenant,j.app,j.key_id)
        WHERE j.tenant=? AND j.app=? AND j.id=? FOR SHARE`, i.Tenant, i.application, job).Scan(&j.state, &name, &revision, &labels, &j.maxTokens, &valid)
	if errors.Is(err, sql.ErrNoRows) {
		return j, ErrMissing
	}
	if err != nil {
		return j, err
	}
	if !valid {
		return j, ErrDenied
	}
	j.pool, err = fetchPool(ctx, tx, i.Tenant, name, revision)
	if err != nil {
		return j, err
	}
	class, err := fetchClass(ctx, tx, i.Tenant, app.Class, 0)
	if err != nil {
		return j, err
	}
	if !class.Enabled || j.pool.Domain != class.Domain || !slices.Contains(class.Pools, name) || !slices.Contains(app.Models, j.pool.Model) || (len(class.Applications) > 0 && !slices.Contains(class.Applications, app.Name)) {
		return j, ErrDenied
	}
	err = json.Unmarshal(labels, &j.labels)
	return j, err
}

// Limits count ready physical slots. An idle reservation can be lent only while the
// pool has no waiting or running online request. Shrinking capacity drains existing work.
func classificationLimit(ctx context.Context, tx *sql.Tx, tenant string, pool CapacityPool) (int, error) {
	var p BatchPolicy
	err := tx.QueryRowContext(ctx, "SELECT online_reserved,batch_concurrency,borrow_idle FROM classification_pool_policy WHERE tenant=? AND pool=?", tenant, pool.Name).Scan(&p.OnlineReserved, &p.Concurrency, &p.BorrowIdle)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	targets, err := readyTargets(ctx, tx, tenant, pool.Pack, "", pool.Name)
	if err != nil {
		return 0, err
	}
	slots := 0
	for _, t := range targets {
		slots += min(t.Slots, pool.Slots)
	}
	if p.BorrowIdle {
		var online bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM inference_requests r LEFT JOIN inference_reservations v ON v.tenant=r.tenant AND v.request_id=r.id
        LEFT JOIN classification_attempts a ON a.tenant=r.tenant AND a.request_id=r.id
        WHERE r.tenant=? AND r.state IN ('queued','bound') AND r.deadline>UTC_TIMESTAMP(6) AND a.job IS NULL AND (v.pool=? OR (v.id IS NULL AND r.pack=?)))`, tenant, pool.Name, pool.Pack).Scan(&online)
		if err != nil {
			return 0, err
		}
		if !online {
			return min(slots, p.Concurrency), nil
		}
	}
	return max(0, min(slots-p.OnlineReserved, p.Concurrency)), nil
}

func (s *Store) ClaimClassification(ctx context.Context, i Identity, job string) (ClassificationClaim, error) {
	return transaction(ctx, s, func(tx *sql.Tx) (ClassificationClaim, error) {
		c := ClassificationClaim{Job: job, requestKey: "batch-" + randomHex(16)}
		if !i.ManagedApplication() {
			return c, ErrDenied
		}
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return c, err
		}
		j, err := classificationSpecFor(ctx, tx, i, job)
		if err != nil {
			return c, err
		}
		if j.state != "queued" {
			return c, ErrConflict
		}
		c.Pool, c.Labels, c.Instruction, c.MaxTokens = j.pool, j.labels, classifyInstruction(j.labels), j.maxTokens
		limit, err := classificationLimit(ctx, tx, i.Tenant, j.pool)
		if err != nil {
			return c, err
		}
		var active int
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM classification_attempts a
            JOIN classification_jobs j ON (j.tenant,j.id)=(a.tenant,a.job)
            JOIN classification_rows r ON (r.tenant,r.job,r.line_number)=(a.tenant,a.job,a.line_number)
            LEFT JOIN inference_requests q ON (q.tenant,q.id)=(a.tenant,a.request_id)
            WHERE a.tenant=? AND j.pool=? AND (q.state='bound' OR
            (r.attempt=a.attempt AND r.state='running' AND r.lease_until>UTC_TIMESTAMP(6)))`, i.Tenant, j.pool.Name).Scan(&active)
		if err != nil {
			return c, err
		}
		if active >= limit {
			return c, ErrCapacity
		}
		err = tx.QueryRowContext(ctx, `SELECT line_number,row_key,input_text,attempt+1 FROM classification_rows WHERE tenant=? AND job=?
            AND (state='pending' OR (state='running' AND lease_until<=UTC_TIMESTAMP(6))) ORDER BY line_number LIMIT 1 FOR UPDATE`, i.Tenant, job).Scan(&c.Line, &c.Key, &c.Input, &c.Attempt)
		if errors.Is(err, sql.ErrNoRows) {
			return c, ErrCapacity
		}
		if err != nil {
			return c, err
		}
		if c.Attempt > 1 {
			_, err = tx.ExecContext(ctx, `UPDATE classification_attempts SET finished_at=UTC_TIMESTAMP(6),failure='lease-expired' WHERE tenant=? AND job=? AND line_number=? AND attempt=? AND finished_at IS NULL`, i.Tenant, job, c.Line, c.Attempt-1)
			if err != nil {
				return c, err
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE classification_rows SET state='running',attempt=?,lease_until=UTC_TIMESTAMP(6)+INTERVAL 90 SECOND,
            first_error=IF(attempt>1,COALESCE(first_error,'lease-expired'),first_error) WHERE tenant=? AND job=? AND line_number=?`, c.Attempt, i.Tenant, job, c.Line)
		if err != nil {
			return c, err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO classification_attempts(tenant,job,line_number,attempt) VALUES(?,?,?,?)", i.Tenant, job, c.Line, c.Attempt)
		return c, err
	})
}

func requireCurrentClaim(ctx context.Context, tx *sql.Tx, tenant string, c ClassificationClaim) error {
	var ok bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM classification_rows WHERE tenant=? AND job=? AND line_number=? AND attempt=?
        AND state='running' AND lease_until>UTC_TIMESTAMP(6))`, tenant, c.Job, c.Line, c.Attempt).Scan(&ok)
	if err == nil && !ok {
		return ErrConflict
	}
	return err
}

func checkClassificationDispatch(ctx context.Context, tx *sql.Tx, i Identity, id string) error {
	var c ClassificationClaim
	err := tx.QueryRowContext(ctx, "SELECT job,line_number,attempt FROM classification_attempts WHERE tenant=? AND request_id=?", i.Tenant, id).Scan(&c.Job, &c.Line, &c.Attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	j, err := classificationSpecFor(ctx, tx, i, c.Job)
	if err != nil {
		return err
	}
	if j.state != "queued" {
		return ErrConflict
	}
	if err = requireCurrentClaim(ctx, tx, i.Tenant, c); err != nil {
		return err
	}
	limit, err := classificationLimit(ctx, tx, i.Tenant, j.pool)
	if err != nil {
		return err
	}
	var bound int
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM classification_attempts a JOIN classification_jobs j ON (j.tenant,j.id)=(a.tenant,a.job)
        JOIN inference_requests q ON (q.tenant,q.id)=(a.tenant,a.request_id) WHERE a.tenant=? AND j.pool=? AND q.state='bound'`, i.Tenant, j.pool.Name).Scan(&bound)
	if err == nil && bound >= limit {
		return ErrCapacity
	}
	return err
}
