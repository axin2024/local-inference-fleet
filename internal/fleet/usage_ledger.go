package fleet

import (
	"context"
	"strings"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type UsageLedgerFilter struct {
	RequestFilter
	Pool   string
	Object string
}

type UsageLedgerPage struct {
	Entries []UsageLedgerEntry `json:"entries"`
	Before  string             `json:"next_before,omitempty"`
}

type UsageLedgerEntry struct {
	ReservationID    string      `json:"reservation_id"`
	RequestID        string      `json:"request_id,omitempty"`
	RetryOf          string      `json:"retry_of,omitempty"`
	Model            string      `json:"model"`
	Pool             string      `json:"pool"`
	PoolRevision     uint64      `json:"pool_revision"`
	ActualPool       string      `json:"actual_pool,omitempty"`
	ActualRevision   *uint64     `json:"actual_pool_revision,omitempty"`
	ReservationState string      `json:"reservation_state"`
	RequestState     string      `json:"request_state,omitempty"`
	Reason           string      `json:"queue_reason"`
	Failure          string      `json:"error_kind,omitempty"`
	Created          time.Time   `json:"created_at"`
	UsageID          string      `json:"usage_id,omitempty"`
	Usage            *UsageSlice `json:"usage,omitempty"`
	SettledTokens    *int64      `json:"settled_tokens"`
}

func (s *Store) UsageLedger(ctx context.Context, i Identity, filter UsageLedgerFilter) (UsageLedgerPage, error) {
	if !i.Can("operator") {
		return UsageLedgerPage{}, ErrDenied
	}
	if !validReportWindow(filter.RequestFilter) || filter.From.IsZero() || filter.Until.IsZero() ||
		filter.Until.Sub(filter.From) > 31*24*time.Hour || filter.State != "" ||
		(filter.Pool != "" && !warehouse.ValidID(filter.Pool)) ||
		(filter.Object != "" && !instanceID.MatchString(filter.Object)) ||
		(filter.Before != "" && !instanceID.MatchString(filter.Before)) {
		return UsageLedgerPage{}, ErrInvalid
	}
	where := " WHERE v.tenant=? AND v.created_at>=? AND v.created_at<?"
	args := []any{i.Tenant, filter.From.UTC(), filter.Until.UTC()}
	actorFilter := strings.ReplaceAll(applicationActorFilter, "=r.", "=v.")
	if i.Role == "operator" {
		where += " AND " + actorFilter
		args = append(args, i.Actor)
	}
	if filter.Model != "" {
		where += " AND v.model=?"
		args = append(args, filter.Model)
	}
	if filter.Pool != "" {
		where += " AND (v.pool=? OR v.actual_pool=?)"
		args = append(args, filter.Pool, filter.Pool)
	}
	if filter.Object != "" {
		where += " AND (v.id=? OR v.request_id=?)"
		args = append(args, filter.Object, filter.Object)
	}
	if filter.Before != "" {
		var created time.Time
		cursor, cursorArgs := "SELECT v.created_at FROM inference_reservations v WHERE v.tenant=? AND v.id=?", []any{i.Tenant, filter.Before}
		if i.Role == "operator" {
			cursor += " AND " + actorFilter
			cursorArgs = append(cursorArgs, i.Actor)
		}
		err := s.db.QueryRowContext(ctx, cursor, cursorArgs...).Scan(&created)
		if err != nil {
			return UsageLedgerPage{}, missing(err)
		}
		where += " AND (v.created_at<? OR (v.created_at=? AND v.id<?))"
		args = append(args, created, created, filter.Before)
	}
	const pageSize = 100
	rows, err := s.db.QueryContext(ctx, `SELECT v.id,COALESCE(v.request_id,''),COALESCE(v.retry_of,''),v.model,
		v.pool,v.pool_revision,COALESCE(v.actual_pool,''),v.actual_revision,v.state,COALESCE(r.state,''),
		v.queue_reason,COALESCE(r.error_kind,''),v.created_at,COALESCE(u.reservation,''),COALESCE(u.actual_pack,''),
		COALESCE(u.tariff_revision,0),COALESCE(u.input_rate,0),COALESCE(u.output_rate,0),u.prompt_tokens,
		u.generated_tokens,COALESCE(u.usage_source,''),u.charge_micros,u.settled_at
		FROM inference_reservations v
		LEFT JOIN inference_requests r ON (r.tenant,r.id)=(v.tenant,v.request_id)
		LEFT JOIN capacity_usage u ON (u.tenant,u.reservation)=(v.tenant,v.id)`+
		where+` ORDER BY v.created_at DESC,v.id DESC LIMIT ?`, append(args, pageSize+1)...)
	if err != nil {
		return UsageLedgerPage{}, err
	}
	defer rows.Close()
	page := UsageLedgerPage{Entries: make([]UsageLedgerEntry, 0)}
	for rows.Next() {
		var entry UsageLedgerEntry
		var usage UsageSlice
		if err := rows.Scan(&entry.ReservationID, &entry.RequestID, &entry.RetryOf, &entry.Model, &entry.Pool, &entry.PoolRevision,
			&entry.ActualPool, &entry.ActualRevision, &entry.ReservationState, &entry.RequestState, &entry.Reason, &entry.Failure,
			&entry.Created, &entry.UsageID, &usage.Pack, &usage.Tariff.Revision, &usage.Tariff.InputMicros, &usage.Tariff.OutputMicros,
			&usage.Prompt, &usage.Generated, &usage.Source, &usage.Charge, &usage.Settled); err != nil {
			return UsageLedgerPage{}, err
		}
		if entry.UsageID != "" {
			entry.Usage = &usage
			if usage.Settled != nil && usage.Prompt != nil && usage.Generated != nil {
				total := *usage.Prompt + *usage.Generated
				entry.SettledTokens = &total
			}
		}
		page.Entries = append(page.Entries, entry)
	}
	if len(page.Entries) > pageSize {
		page.Entries = page.Entries[:pageSize]
		page.Before = page.Entries[pageSize-1].ReservationID
	}
	return page, rows.Err()
}
