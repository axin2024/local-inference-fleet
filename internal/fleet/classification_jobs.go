package fleet

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type ClassificationJob struct {
	ID    string `json:"id,omitempty"`
	State string `json:"state"`
	BatchPreview
}

func classificationAccess(ctx context.Context, tx *sql.Tx, i Identity) (Application, error) {
	if !i.ManagedApplication() {
		return Application{}, ErrDenied
	}
	var live bool
	err := tx.QueryRowContext(ctx, "SELECT revoked_at IS NULL AND expires_at>UTC_TIMESTAMP(6) FROM fleet_app_keys WHERE tenant=? AND app=? AND id=? FOR SHARE", i.Tenant, i.application, i.keyID).Scan(&live)
	if errors.Is(err, sql.ErrNoRows) || !live && err == nil {
		return Application{}, ErrDenied
	}
	if err != nil {
		return Application{}, err
	}
	return getApplication(ctx, tx, i.Tenant, i.application)
}

func (s *Store) SubmitClassification(ctx context.Context, i Identity, key string, input ClassificationInput, acceptValid bool) (ClassificationJob, error) {
	if key != "" && !dedupeKey.MatchString(key) {
		return ClassificationJob{}, ErrInvalid
	}
	rows, invalid, err := parseBatchInput(input)
	if err != nil {
		return ClassificationJob{}, err
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return ClassificationJob{}, err
	}
	digest := warehouse.Digest(encoded)
	return transaction(ctx, s, func(tx *sql.Tx) (ClassificationJob, error) {
		var job ClassificationJob
		if !i.ManagedApplication() {
			return job, ErrDenied
		}
		if key != "" {
			if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
				return job, err
			}
		}
		app, err := classificationAccess(ctx, tx, i)
		if err != nil {
			return job, err
		}
		if key != "" {
			var prior string
			var preview []byte
			err := tx.QueryRowContext(ctx, "SELECT id,state,input_digest,preview FROM classification_jobs WHERE tenant=? AND app=? AND request_key=?", i.Tenant, i.application, key).Scan(&job.ID, &job.State, &prior, &preview)
			if err == nil {
				if prior != digest {
					return job, ErrConflict
				}
				err = json.Unmarshal(preview, &job.BatchPreview)
				return job, err
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return job, err
			}
		}
		pool, err := fetchPool(ctx, tx, i.Tenant, input.Pool, 0)
		if err != nil {
			return job, err
		}
		class, err := fetchClass(ctx, tx, i.Tenant, app.Class, 0)
		if err != nil {
			return job, err
		}
		if !class.Enabled || pool.Domain != class.Domain || pool.Pack != input.Pack || !slices.Contains(class.Pools, pool.Name) || !slices.Contains(app.Models, pool.Model) ||
			(len(class.Applications) > 0 && !slices.Contains(class.Applications, i.application)) {
			return job, ErrDenied
		}
		plan := BatchPreview{Errors: invalid, Pool: pool.Name, Pack: pool.Pack, Revision: pool.Revision}
		eligible := make([]batchInputRow, 0, len(rows))
		for _, r := range rows {
			if r.inputBound+input.MaxTokens > pool.MaxContext || r.inputBound > class.InputBudget || input.MaxTokens > class.OutputBudget {
				plan.Errors = append(plan.Errors, BatchInputError{r.line, "token_limit"})
				continue
			}
			fee := pool.Tariff.estimate(r.inputBound, input.MaxTokens)
			if fee > math.MaxUint64-plan.MaxFee {
				return job, ErrInvalid
			}
			plan.MaxFee += fee
			plan.MaxTokens += int64(r.inputBound + input.MaxTokens)
			eligible = append(eligible, r)
		}
		slices.SortFunc(plan.Errors, func(a, b BatchInputError) int { return cmp.Compare(a.Line, b.Line) })
		plan.Accepted = len(eligible)
		job = ClassificationJob{State: "preview", BatchPreview: plan}
		if key == "" {
			return job, nil
		}
		if len(eligible) == 0 || len(plan.Errors) > 0 && !acceptValid {
			return job, ErrInvalid
		}
		labels, err := document(input.Labels)
		if err != nil {
			return job, err
		}
		preview, err := document(plan)
		if err != nil {
			return job, err
		}
		job.ID = randomHex(16)
		job.State = "queued"
		_, err = tx.ExecContext(ctx, `INSERT INTO classification_jobs(tenant,id,app,key_id,request_key,input_digest,pool,pool_revision,labels,max_output_tokens,preview)
			VALUES(?,?,?,?,?,?,?,?,?,?,?)`, i.Tenant, job.ID, i.application, i.keyID, key, digest, pool.Name, pool.Revision, labels, input.MaxTokens, preview)
		if err != nil {
			return job, err
		}
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO classification_rows(tenant,job,line_number,row_key,input_text,reference_label) VALUES(?,?,?,?,?,NULLIF(?,''))`)
		if err != nil {
			return job, err
		}
		defer stmt.Close()
		for _, r := range eligible {
			if _, err := stmt.ExecContext(ctx, i.Tenant, job.ID, r.line, r.Key, r.Input, r.Reference); err != nil {
				return job, err
			}
		}
		return job, nil
	})
}
