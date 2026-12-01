package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
)

type ClassificationResult struct {
	Line       int    `json:"line"`
	Key        string `json:"key"`
	State      string `json:"state"`
	Attempt    int    `json:"attempt"`
	Label      string `json:"label,omitempty"`
	Pack       string `json:"pack,omitempty"`
	Version    string `json:"model_version,omitempty"`
	Request    string `json:"request,omitempty"`
	FirstError string `json:"first_error,omitempty"`
}

func (s *Store) FinishClassification(ctx context.Context, i Identity, c ClassificationClaim, label string) (ClassificationResult, error) {
	// Work already dispatched can settle after a key is revoked. The attempt's own
	// metered inference receipt supplies its model, failure and terminal state.
	return transaction(ctx, s, func(tx *sql.Tx) (ClassificationResult, error) {
		out := ClassificationResult{Line: c.Line, Key: c.Key, Attempt: c.Attempt}
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return out, err
		}
		if err := requireCurrentClaim(ctx, tx, i.Tenant, c); err != nil {
			return out, err
		}
		var requestState, reason string
		err := tx.QueryRowContext(ctx, `SELECT COALESCE(a.request_id,''),COALESCE(q.state,''),COALESCE(q.pack,''),COALESCE(t.model_version,''),
            COALESCE(q.error_kind,''),COALESCE(r.first_error,'') FROM classification_attempts a JOIN classification_rows r
            ON (r.tenant,r.job,r.line_number)=(a.tenant,a.job,a.line_number) LEFT JOIN inference_requests q ON (q.tenant,q.id)=(a.tenant,a.request_id)
            LEFT JOIN inference_attempts t ON (t.tenant,t.request_id)=(q.tenant,q.id)
            WHERE a.tenant=? AND a.job=? AND a.line_number=? AND a.attempt=?`, i.Tenant, c.Job, c.Line, c.Attempt).Scan(&out.Request, &requestState, &out.Pack, &out.Version, &reason, &out.FirstError)
		if err != nil {
			return out, err
		}
		if requestState == "bound" || requestState == "queued" {
			return out, ErrConflict
		}
		out.State = "failed"
		switch {
		case requestState == "completed" && out.Pack == c.Pool.Pack && slices.Contains(c.Labels, label):
			out.State, out.Label = "succeeded", label
		case requestState == "completed":
			reason = "invalid-classification-result"
		case requestState == "cancelled" || requestState == "":
			out.State = "pending"
			if reason == "" {
				reason = "dispatch-interrupted"
			}
		case reason == "":
			reason = "inference-failed"
		}
		if out.FirstError == "" {
			out.FirstError = reason
		}
		result, err := json.Marshal(out)
		if err != nil {
			return out, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE classification_rows SET state=?,lease_until=NULL,result=?,first_error=NULLIF(?,'')
            WHERE tenant=? AND job=? AND line_number=?`, out.State, result, out.FirstError, i.Tenant, c.Job, c.Line)
		if err != nil {
			return out, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE classification_attempts SET finished_at=UTC_TIMESTAMP(6),failure=NULLIF(?,'')
            WHERE tenant=? AND job=? AND line_number=? AND attempt=?`, reason, i.Tenant, c.Job, c.Line, c.Attempt)
		if err != nil {
			return out, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE classification_jobs SET state='complete' WHERE tenant=? AND id=?
            AND NOT EXISTS(SELECT 1 FROM classification_rows WHERE tenant=? AND job=? AND state IN ('pending','running'))`, i.Tenant, c.Job, i.Tenant, c.Job)
		return out, err
	})
}

type ClassificationStatus struct {
	Job     string                 `json:"job"`
	State   string                 `json:"state"`
	Counts  map[string]int         `json:"counts"`
	Results []ClassificationResult `json:"results,omitempty"`
}

func (s *Store) ClassificationStatus(ctx context.Context, i Identity, job, action string, details bool) (ClassificationStatus, error) {
	return transaction(ctx, s, func(tx *sql.Tx) (ClassificationStatus, error) {
		result := ClassificationStatus{Job: job, Counts: map[string]int{"pending": 0, "running": 0, "succeeded": 0, "failed": 0}}
		if action != "" {
			if !i.ManagedApplication() {
				return result, ErrDenied
			}
			if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
				return result, err
			}
		}
		j, err := classificationSpecFor(ctx, tx, i, job)
		if err != nil {
			return result, err
		}
		result.State = j.state
		switch action {
		case "":
		case "pause":
			if j.state != "complete" {
				result.State = "paused"
			}
		case "resume":
			if j.state == "paused" {
				result.State = "queued"
			}
		case "retry":
			res, err := tx.ExecContext(ctx, "UPDATE classification_rows SET state='pending',result=NULL WHERE tenant=? AND job=? AND state='failed'", i.Tenant, job)
			if err != nil {
				return result, err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return result, err
			}
			if n > 0 && j.state == "complete" {
				result.State = "queued"
			}
		default:
			return result, ErrInvalid
		}
		if result.State != j.state {
			_, err = tx.ExecContext(ctx, "UPDATE classification_jobs SET state=? WHERE tenant=? AND id=?", result.State, i.Tenant, job)
			if err != nil {
				return result, err
			}
		}
		if !details {
			rows, err := tx.QueryContext(ctx, "SELECT state,COUNT(*) FROM classification_rows WHERE tenant=? AND job=? GROUP BY state", i.Tenant, job)
			if err != nil {
				return result, err
			}
			defer rows.Close()
			for rows.Next() {
				var state string
				var n int
				if err = rows.Scan(&state, &n); err != nil {
					return result, err
				}
				result.Counts[state] = n
			}
			return result, rows.Err()
		}
		rows, err := tx.QueryContext(ctx, `SELECT line_number,row_key,state,attempt,COALESCE(first_error,''),result FROM classification_rows WHERE tenant=? AND job=? ORDER BY line_number`, i.Tenant, job)
		if err != nil {
			return result, err
		}
		defer rows.Close()
		for rows.Next() {
			var r ClassificationResult
			var stored []byte
			if err = rows.Scan(&r.Line, &r.Key, &r.State, &r.Attempt, &r.FirstError, &stored); err != nil {
				return result, err
			}
			if stored != nil && (r.State == "succeeded" || r.State == "failed") {
				if err = json.Unmarshal(stored, &r); err != nil {
					return result, err
				}
			}
			result.Counts[r.State]++
			result.Results = append(result.Results, r)
		}
		return result, rows.Err()
	})
}

type QualityExample struct {
	Line     int    `json:"line"`
	Key      string `json:"key"`
	Input    string `json:"input"`
	Expected string `json:"expected"`
	Actual   string `json:"actual"`
	State    string `json:"state"`
	Version  string `json:"model_version"`
	Pack     string `json:"pack"`
}
type ClassificationQuality struct {
	Sample   int              `json:"sample"`
	Valid    int              `json:"schema_valid"`
	Correct  int              `json:"correct"`
	Accuracy *float64         `json:"accuracy"`
	Errors   map[string]int   `json:"errors_by_reference"`
	Examples []QualityExample `json:"mismatches"`
}

func (s *Store) ClassificationQuality(ctx context.Context, i Identity, job string, freeze int) (ClassificationQuality, error) {
	return transaction(ctx, s, func(tx *sql.Tx) (ClassificationQuality, error) {
		out := ClassificationQuality{Errors: map[string]int{}, Examples: []QualityExample{}}
		if freeze < 0 || freeze > 1000 {
			return out, ErrInvalid
		}
		if !i.ManagedApplication() {
			return out, ErrDenied
		}
		if freeze > 0 {
			if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
				return out, err
			}
		}
		spec, err := classificationSpecFor(ctx, tx, i, job)
		if err != nil {
			return out, err
		}
		if freeze > 0 {
			var prior int
			if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM classification_samples WHERE tenant=? AND job=?", i.Tenant, job).Scan(&prior); err != nil {
				return out, err
			}
			if prior != 0 && prior != freeze {
				return out, ErrConflict
			}
			if prior == 0 {
				res, err := tx.ExecContext(ctx, `INSERT INTO classification_samples(tenant,job,line_number,expected)
                    SELECT tenant,job,line_number,reference_label FROM classification_rows WHERE tenant=? AND job=? AND reference_label IS NOT NULL ORDER BY line_number LIMIT ?`, i.Tenant, job, freeze)
				if err != nil {
					return out, err
				}
				n, err := res.RowsAffected()
				if err != nil {
					return out, err
				}
				if int(n) != freeze {
					return out, ErrInvalid
				}
			}
		}
		rows, err := tx.QueryContext(ctx, `SELECT r.line_number,r.row_key,r.input_text,s.expected,r.state,r.result FROM classification_samples s JOIN classification_rows r
            ON (r.tenant,r.job,r.line_number)=(s.tenant,s.job,s.line_number) WHERE s.tenant=? AND s.job=? ORDER BY s.line_number`, i.Tenant, job)
		if err != nil {
			return out, err
		}
		defer rows.Close()
		for rows.Next() {
			var x QualityExample
			var raw []byte
			if err = rows.Scan(&x.Line, &x.Key, &x.Input, &x.Expected, &x.State, &raw); err != nil {
				return out, err
			}
			x.Pack = spec.pool.Pack
			var result ClassificationResult
			if raw != nil {
				if err = json.Unmarshal(raw, &result); err != nil {
					return out, err
				}
			}
			x.Actual, x.Version = result.Label, result.Version
			out.Sample++
			if x.State == "succeeded" {
				out.Valid++
				if x.Expected == x.Actual {
					out.Correct++
					continue
				}
			}
			out.Errors[x.Expected]++
			out.Examples = append(out.Examples, x)
		}
		if out.Sample > 0 {
			accuracy := float64(out.Correct) / float64(out.Sample)
			out.Accuracy = &accuracy
		}
		return out, rows.Err()
	})
}
