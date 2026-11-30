package fleet

import (
	"context"
	"time"
)

type ApplicationTokens struct {
	Settled  int64 `json:"settled_tokens"`
	Reserved int64 `json:"reserved_tokens"`
	Requests int64 `json:"requests"`
	Rejected int64 `json:"rejected_requests"`
}

type ApplicationKeyUsage struct {
	ID   string `json:"id"`
	Tail string `json:"tail"`
	ApplicationTokens
}

type ApplicationBudget struct {
	Period    string `json:"period_start"`
	Next      string `json:"next_period_start"`
	Limit     int64  `json:"limit_tokens"`
	Available int64  `json:"available_tokens"`
	ApplicationTokens
	Keys []ApplicationKeyUsage `json:"keys"`
}

const applicationTokenSums = "COALESCE(SUM(charged_tokens),0),COALESCE(SUM(IF(settled_at IS NULL,reserved_tokens,0)),0),COUNT(request_id),COALESCE(SUM(admitted=0),0)"

func applicationTotals(ctx context.Context, q rowQueryer, tenant, app string, period time.Time, key string) (ApplicationTokens, error) {
	var totals ApplicationTokens
	err := q.QueryRowContext(ctx, "SELECT "+applicationTokenSums+" FROM fleet_app_requests WHERE tenant=? AND app=? AND period=? AND (?='' OR key_id=?)",
		tenant, app, period.Format(time.DateOnly), key, key).Scan(&totals.Settled, &totals.Reserved, &totals.Requests, &totals.Rejected)
	return totals, err
}

func (s *Store) ApplicationBudget(ctx context.Context, i Identity, name, cycle string) (ApplicationBudget, error) {
	var now time.Time
	if err := s.db.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&now); err != nil {
		return ApplicationBudget{}, err
	}
	period := monthStart(now)
	if cycle != "" {
		parsed, err := time.Parse("2006-01", cycle)
		if err != nil || parsed.Year() < 1000 || parsed.After(period) {
			return ApplicationBudget{}, ErrInvalid
		}
		period = parsed
	}
	app, err := s.Application(ctx, i, name)
	if err != nil {
		return ApplicationBudget{}, err
	}
	budget := ApplicationBudget{Period: period.Format(time.DateOnly), Next: period.AddDate(0, 1, 0).Format(time.DateOnly),
		Limit: app.MonthlyTokens, Keys: []ApplicationKeyUsage{}}
	query := "SELECT k.id,k.tail," + applicationTokenSums + " FROM fleet_app_keys k" +
		" JOIN fleet_applications a ON (a.tenant,a.app)=(k.tenant,k.app)" +
		" LEFT JOIN fleet_app_requests f ON (f.tenant,f.app,f.key_id)=(k.tenant,k.app,k.id) AND f.period=?" +
		" WHERE k.tenant=? AND k.app=? AND (? OR a.owner=?) GROUP BY k.id,k.tail ORDER BY k.id"
	rows, err := s.db.QueryContext(ctx, query, budget.Period, i.Tenant, name, i.Can(), i.Actor)
	if err != nil {
		return ApplicationBudget{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var key ApplicationKeyUsage
		if err := rows.Scan(&key.ID, &key.Tail, &key.Settled, &key.Reserved, &key.Requests, &key.Rejected); err != nil {
			return ApplicationBudget{}, err
		}
		budget.Keys = append(budget.Keys, key)
		budget.Settled += key.Settled
		budget.Reserved += key.Reserved
		budget.Requests += key.Requests
		budget.Rejected += key.Rejected
	}
	budget.Available = max(budget.Limit-budget.Settled-budget.Reserved, 0)
	return budget, rows.Err()
}

type ApplicationRequest struct {
	Request
	Credential  string `json:"credential_id"`
	KeyTail     string `json:"key_tail"`
	Pool        string `json:"pool,omitempty"`
	ActualModel string `json:"actual_model,omitempty"`
	RouteReason string `json:"scheduling_reason,omitempty"`
	Evaluation  string `json:"evaluation_id,omitempty"`
	Reserved    int    `json:"reserved_tokens"`
	Charged     int64  `json:"charged_tokens"`
	Settled     bool   `json:"settled"`
}

type ApplicationRequestPage struct {
	Requests []ApplicationRequest `json:"requests"`
	Before   string               `json:"next_before,omitempty"`
}

func (s *Store) ApplicationRequests(ctx context.Context, i Identity, app, id string, f RequestFilter) (ApplicationRequestPage, error) {
	if _, err := s.Application(ctx, i, app); err != nil {
		return ApplicationRequestPage{}, err
	}
	if !validReportWindow(f) || (id != "" && !dedupeKey.MatchString(id)) ||
		(f.Before != "" && !instanceID.MatchString(f.Before)) {
		return ApplicationRequestPage{}, ErrInvalid
	}
	switch f.State {
	case "", "queued", "bound", "completed", "cancelled", "partial", "failed":
	default:
		return ApplicationRequestPage{}, ErrInvalid
	}
	where, args := requestWindow(i.Tenant, RequestFilter{From: f.From, Until: f.Until})
	where += " AND m.app=? AND (? OR a_app.owner=?) AND (?='' OR r.id=? OR r.dedupe_key=?) AND (?='' OR r.model=? OR p.model=?) AND (?='' OR r.state=?)"
	args = append(args, app, i.Can(), i.Actor, id, id, id, f.Model, f.Model, f.Model, f.State, f.State)
	if f.Before != "" {
		var enqueued time.Time
		err := s.db.QueryRowContext(ctx, "SELECT r.enqueued_at FROM inference_requests r JOIN fleet_app_requests m ON (m.tenant,m.request_id)=(r.tenant,r.id) WHERE r.tenant=? AND m.app=? AND r.id=?",
			i.Tenant, app, f.Before).Scan(&enqueued)
		if err != nil {
			return ApplicationRequestPage{}, missing(err)
		}
		where += " AND (r.enqueued_at<? OR (r.enqueued_at=? AND r.id<?))"
		args = append(args, enqueued, enqueued, f.Before)
	}
	extra := ",m.key_id,k.tail,COALESCE(v.actual_pool,''),COALESCE(IF(v.actual_pool IS NULL,NULL,p.model),'')," +
		"COALESCE(v.queue_reason,''),COALESCE(v.evaluation,''),m.reserved_tokens,m.charged_tokens,m.settled_at IS NOT NULL"
	joins := " JOIN fleet_app_requests m ON (m.tenant,m.request_id)=(r.tenant,r.id)" +
		" JOIN fleet_applications a_app ON (a_app.tenant,a_app.app)=(m.tenant,m.app)" +
		" JOIN fleet_app_keys k ON (k.tenant,k.app,k.id)=(m.tenant,m.app,m.key_id)" +
		" LEFT JOIN inference_reservations v ON (v.tenant,v.request_id)=(r.tenant,r.id)" +
		" LEFT JOIN packs p ON (p.tenant,p.digest)=(r.tenant,r.pack)"
	const pageSize = 100
	rows, err := s.db.QueryContext(ctx, requestColumns+extra+requestTables+joins+where+" ORDER BY r.enqueued_at DESC,r.id DESC LIMIT ?", append(args, pageSize+1)...)
	if err != nil {
		return ApplicationRequestPage{}, err
	}
	defer rows.Close()
	page := ApplicationRequestPage{Requests: []ApplicationRequest{}}
	for rows.Next() {
		var value ApplicationRequest
		value.Request, err = scanRequest(rows, &value.Credential, &value.KeyTail, &value.Pool, &value.ActualModel, &value.RouteReason,
			&value.Evaluation, &value.Reserved, &value.Charged, &value.Settled)
		if err != nil {
			return ApplicationRequestPage{}, err
		}
		page.Requests = append(page.Requests, value)
	}
	if len(page.Requests) > pageSize {
		page.Requests = page.Requests[:pageSize]
		page.Before = page.Requests[pageSize-1].ID
	}
	return page, rows.Err()
}
