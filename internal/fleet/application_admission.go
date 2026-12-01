package fleet

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type ApplicationRejection struct {
	Reason string
}

func (r *ApplicationRejection) Error() string { return r.Reason }

func (s *Store) AdmitApplication(ctx context.Context, i Identity, x Submission) (Request, error) {
	return s.admitApplication(ctx, i, x, nil)
}

func (s *Store) AdmitClassification(ctx context.Context, i Identity, x Submission, claim ClassificationClaim) (Request, error) {
	return s.admitApplication(ctx, i, x, &claim)
}

func (s *Store) admitApplication(ctx context.Context, i Identity, x Submission, claim *ClassificationClaim) (Request, error) {
	if !i.ManagedApplication() || !i.Can("application") {
		return Request{}, ErrDenied
	}
	if !dedupeKey.MatchString(x.Deduplication) || !warehouse.ValidID(x.Model) || !warehouse.ValidDigest(x.Digest) ||
		!warehouse.ValidDigest(x.ComparisonHash) || x.Context < 1 || x.Context > 262144 ||
		x.MaxTokens < 1 || x.MaxTokens > 8192 || x.Version != "" || x.Timeout < 2*time.Second || x.Timeout > 180*time.Second {
		return Request{}, ErrInvalid
	}
	entry, err := transaction(ctx, s, func(tx *sql.Tx) (Request, error) {
		_, quota, err := lockTenant(ctx, tx, i.Tenant)
		if err != nil {
			return Request{}, err
		}
		var now time.Time
		if claim != nil {
			spec, err := classificationSpecFor(ctx, tx, i, claim.Job)
			if err != nil {
				return Request{}, err
			}
			if spec.state != "queued" || x.Model != spec.pool.Model || x.Deduplication != claim.RequestKey() {
				return Request{}, ErrConflict
			}
			if err = requireCurrentClaim(ctx, tx, i.Tenant, *claim); err != nil {
				return Request{}, err
			}
			claim.Pool = spec.pool
		}
		err = tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6) FROM fleet_app_keys WHERE tenant=? AND app=? AND id=? AND revoked_at IS NULL AND expires_at>UTC_TIMESTAMP(6)",
			i.Tenant, i.application, i.keyID).Scan(&now)
		if errors.Is(err, sql.ErrNoRows) {
			return Request{}, ErrDenied
		}
		if err != nil {
			return Request{}, err
		}
		prior, err := scanRequest(tx.QueryRowContext(ctx, requestSelect+" WHERE r.tenant=? AND r.actor=? AND r.dedupe_key=?",
			i.Tenant, i.Actor, x.Deduplication))
		if err == nil {
			if prior.inputDigest != x.Digest {
				return Request{}, fmt.Errorf("%w: request identity reused with different input", ErrConflict)
			}
			prior.Replayed = true
			return prior, nil
		}
		if !errors.Is(err, ErrMissing) {
			return Request{}, err
		}
		app, err := getApplication(ctx, tx, i.Tenant, i.application)
		if err != nil {
			return Request{}, err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE fleet_app_keys SET last_used_at=? WHERE tenant=? AND app=? AND id=?", now, i.Tenant, i.application, i.keyID); err != nil {
			return Request{}, err
		}
		deadline := now.Add(x.Timeout)
		period := monthStart(now)
		link := func(entry Request, err error) (Request, error) {
			if err != nil || claim == nil {
				return entry, err
			}
			_, err = tx.ExecContext(ctx, "UPDATE classification_attempts SET request_id=? WHERE tenant=? AND job=? AND line_number=? AND attempt=?", entry.ID, i.Tenant, claim.Job, claim.Line, claim.Attempt)
			return entry, err
		}
		reject := func(reason string) (Request, error) {
			return link(recordApplicationRejection(ctx, tx, i, x, period, deadline, reason))
		}
		if !slices.Contains(app.Models, x.Model) {
			return reject("application-model-not-allowed")
		}
		var recent int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM fleet_app_requests WHERE tenant=? AND app=? AND admitted=1 AND created_at>?",
			i.Tenant, app.Name, now.Add(-time.Minute)).Scan(&recent); err != nil {
			return Request{}, err
		}
		if recent >= app.RequestsPerMinute {
			return reject("application-rate-limit")
		}
		reserved := x.Context + x.MaxTokens
		used, err := applicationTotals(ctx, tx, i.Tenant, app.Name, period, "")
		if err != nil {
			return Request{}, err
		}
		if used.Settled+used.Reserved+int64(reserved) > app.MonthlyTokens {
			return reject("application-monthly-budget")
		}
		input := ReservationInput{Class: app.Class, Model: x.Model, Task: "chat",
			InputTokens: x.Context, MaxOutput: x.MaxTokens, Deadline: deadline,
			Fallbacks: slices.DeleteFunc(slices.Clone(app.Models), func(model string) bool { return model == x.Model })}
		if claim != nil {
			input.pinnedPool, input.pinnedRevision = claim.Pool.Name, claim.Pool.Revision
			input.Fallbacks = []string{}
		}
		r, err := reserve(ctx, tx, i, quota, x.Deduplication, input)
		switch {
		case errors.Is(err, ErrMissing):
			return reject("service-class-unavailable")
		case errors.Is(err, ErrContext):
			return reject("service-class-model-or-context")
		case err != nil:
			return Request{}, err
		case r.State == "rejected":
			return reject(r.Reason)
		}
		entry, err := attachReservation(ctx, tx, i, quota, r.ID, x.Deduplication, x)
		if errors.Is(err, ErrCapacity) {
			if _, err := tx.ExecContext(ctx, "UPDATE inference_reservations SET state='rejected',queue_reason='tenant-queue-limit',released_at=UTC_TIMESTAMP(6) WHERE tenant=? AND id=?", i.Tenant, r.ID); err != nil {
				return Request{}, err
			}
			return reject("tenant-queue-limit")
		}
		if err != nil {
			return Request{}, err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO fleet_app_requests(tenant,app,request_id,key_id,period,reserved_tokens,admitted) VALUES(?,?,?,?,?,?,1)",
			i.Tenant, app.Name, entry.ID, i.keyID, period, reserved)
		return link(entry, err)
	})
	if err == nil && entry.State == "failed" && !entry.Replayed {
		err = &ApplicationRejection{Reason: entry.Failure}
	}
	return entry, err
}

func monthStart(now time.Time) time.Time {
	year, month, _ := now.UTC().Date()
	return time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
}

func recordApplicationRejection(ctx context.Context, tx *sql.Tx, i Identity, x Submission, period, deadline time.Time, reason string) (Request, error) {
	id := randomHex(16)
	if _, err := tx.ExecContext(ctx, "INSERT INTO inference_requests(tenant,id,actor,dedupe_key,input_digest,model,requested_version,context_tokens,max_tokens,streaming,state,deadline,error_kind,ended_at) VALUES(?,?,?,?,?,?,'',?,?,?,'failed',?,?,UTC_TIMESTAMP(6))",
		i.Tenant, id, i.Actor, x.Deduplication, x.Digest, x.Model, x.Context, x.MaxTokens, x.Streaming, deadline, reason); err != nil {
		return Request{}, fmt.Errorf("record application rejection: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO fleet_app_requests(tenant,app,request_id,key_id,period,reserved_tokens,admitted,settled_at) VALUES(?,?,?,?,?,0,0,UTC_TIMESTAMP(6))",
		i.Tenant, i.application, id, i.keyID, period); err != nil {
		return Request{}, err
	}
	return getRequest(ctx, tx, i.Tenant, id)
}

func settleApplication(ctx context.Context, tx *sql.Tx, tenant, request string, done Completion) error {
	// Missing engine readings remain NULL on the request; only observed tokens are charged.
	_, err := tx.ExecContext(ctx, "UPDATE fleet_app_requests SET charged_tokens=COALESCE(?,0)+COALESCE(?,0),settled_at=UTC_TIMESTAMP(6) WHERE tenant=? AND request_id=? AND admitted=1 AND settled_at IS NULL",
		done.Prompt, done.Generated, tenant, request)
	return err
}
