package fleet

import (
	"context"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type RequestFilter struct {
	Model  string
	State  string
	From   time.Time
	Until  time.Time
	Before string
}

type RequestPage struct {
	Requests []Request `json:"requests"`
	Before   string    `json:"next_before,omitempty"`
}

func (s *Store) Requests(ctx context.Context, i Identity, filter RequestFilter) (RequestPage, error) {
	if !i.Can("operator") {
		return RequestPage{}, ErrDenied
	}
	if !validReportWindow(filter) {
		return RequestPage{}, ErrInvalid
	}
	switch filter.State {
	case "", "queued", "bound", "completed", "cancelled", "partial", "failed":
	default:
		return RequestPage{}, ErrInvalid
	}
	where, args := requestWindow(i.Tenant, filter)
	if i.Role == "operator" {
		where += " AND " + applicationActorFilter
		args = append(args, i.Actor)
	}
	if filter.State != "" {
		where += " AND r.state=?"
		args = append(args, filter.State)
	}
	if filter.Before != "" {
		if !instanceID.MatchString(filter.Before) {
			return RequestPage{}, ErrInvalid
		}
		var enqueued time.Time
		query := "SELECT r.enqueued_at FROM inference_requests r WHERE r.tenant=? AND r.id=?"
		cursorArgs := []any{i.Tenant, filter.Before}
		if i.Role == "operator" {
			query += " AND " + applicationActorFilter
			cursorArgs = append(cursorArgs, i.Actor)
		}
		err := s.db.QueryRowContext(ctx, query, cursorArgs...).Scan(&enqueued)
		if err != nil {
			return RequestPage{}, missing(err)
		}
		where += " AND (r.enqueued_at<? OR (r.enqueued_at=? AND r.id<?))"
		args = append(args, enqueued, enqueued, filter.Before)
	}
	const pageSize = 100
	rows, err := s.db.QueryContext(ctx, requestSelect+where+" ORDER BY r.enqueued_at DESC,r.id DESC LIMIT ?", append(args, pageSize+1)...)
	if err != nil {
		return RequestPage{}, err
	}
	defer rows.Close()
	page := RequestPage{Requests: make([]Request, 0)}
	for rows.Next() {
		value, err := scanRequest(rows)
		if err != nil {
			return RequestPage{}, err
		}
		page.Requests = append(page.Requests, value)
	}
	if len(page.Requests) > pageSize {
		page.Requests = page.Requests[:pageSize]
		page.Before = page.Requests[pageSize-1].ID
	}
	return page, rows.Err()
}

type UsageRow struct {
	Tenant         string `json:"tenant"`
	Model          string `json:"model"`
	PackModel      string `json:"pack_model"`
	Version        string `json:"model_version"`
	State          string `json:"state"`
	Requests       int64  `json:"requests"`
	MeasuredPrompt int64  `json:"attempts_with_prompt_tokens"`
	MeasuredOutput int64  `json:"attempts_with_generated_tokens"`
	PromptTokens   *int64 `json:"prompt_tokens"`
	OutputTokens   *int64 `json:"generated_tokens"`
}

func (s *Store) Usage(ctx context.Context, i Identity, filter RequestFilter) ([]UsageRow, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	if !validReportWindow(filter) || filter.From.IsZero() || filter.Until.IsZero() || filter.Until.Sub(filter.From) > 366*24*time.Hour {
		return nil, ErrInvalid
	}
	where, args := requestWindow(i.Tenant, filter)
	if i.Role == "operator" {
		where += " AND " + applicationActorFilter
		args = append(args, i.Actor)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT r.tenant,r.model,p.model,p.version,r.state,COUNT(*),COUNT(r.prompt_tokens),COUNT(r.generated_tokens),
		SUM(r.prompt_tokens),SUM(r.generated_tokens) FROM inference_requests r JOIN packs p ON (p.tenant,p.digest)=(r.tenant,r.pack)`+
		where+` GROUP BY r.tenant,r.model,p.model,p.version,r.state ORDER BY r.model,p.version,r.state,p.model`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]UsageRow, 0)
	for rows.Next() {
		var row UsageRow
		if err := rows.Scan(&row.Tenant, &row.Model, &row.PackModel, &row.Version, &row.State, &row.Requests,
			&row.MeasuredPrompt, &row.MeasuredOutput, &row.PromptTokens, &row.OutputTokens); err != nil {
			return nil, err
		}
		values = append(values, row)
	}
	return values, rows.Err()
}

func requestWindow(tenant string, filter RequestFilter) (string, []any) {
	where, args := " WHERE r.tenant=?", []any{tenant}
	if filter.Model != "" {
		where += " AND r.model=?"
		args = append(args, filter.Model)
	}
	if !filter.From.IsZero() {
		where += " AND r.enqueued_at>=?"
		args = append(args, filter.From.UTC())
	}
	if !filter.Until.IsZero() {
		where += " AND r.enqueued_at<?"
		args = append(args, filter.Until.UTC())
	}
	return where, args
}

func validReportWindow(filter RequestFilter) bool {
	return (filter.Model == "" || warehouse.ValidID(filter.Model)) &&
		(filter.From.IsZero() || filter.Until.IsZero() || filter.From.Before(filter.Until))
}
