package fleet

import (
	"context"
	"database/sql"
	"time"
)

type ReservationQueue struct {
	WaitedMS   int64          `json:"waited_ms"`
	ObservedAt time.Time      `json:"observed_at"`
	Fair       *FairAdmission `json:"fair_admission,omitempty"`
	Reason     string         `json:"estimate_reason,omitempty"`
	NextCheck  *time.Time     `json:"estimated_recheck_at,omitempty"`
}

type FairAdmission struct {
	Group    string `json:"group"`
	Window   uint64 `json:"window_sequence"`
	Weight   int    `json:"tenant_weight"`
	Weights  int    `json:"group_weight"`
	Share    int    `json:"protected_slots"`
	Limit    int    `json:"window_dispatch_limit"`
	Admitted int    `json:"tenant_admitted"`
}

func reservationQueue(ctx context.Context, tx *sql.Tx, tenant string, r Reservation, now time.Time) (*ReservationQueue, error) {
	request, err := getRequest(ctx, tx, tenant, r.RequestID)
	if err != nil {
		return nil, err
	}
	waited := max(0, now.Sub(request.Enqueued).Milliseconds())
	if request.QueueMS != nil {
		waited = max(0, *request.QueueMS)
	}
	result := &ReservationQueue{WaitedMS: waited, ObservedAt: now}
	if r.State != "queued" {
		return result, nil
	}
	if !now.Before(r.Expires) {
		result.Reason = "deadline-reached"
		return result, nil
	}
	result.Fair, result.NextCheck, err = readFairAdmission(ctx, tx, tenant, now)
	if err != nil {
		return nil, err
	}
	switch {
	case result.NextCheck == nil:
		result.Reason = "instance-or-priority"
	case !result.NextCheck.Before(r.Expires):
		result.Reason, result.NextCheck = "deadline-before-fair-window", nil
	default:
		result.Reason = "fair-window"
	}
	return result, nil
}

func readFairAdmission(ctx context.Context, tx *sql.Tx, tenant string, now time.Time) (*FairAdmission, *time.Time, error) {
	rows, err := tx.QueryContext(ctx, `SELECT g.id,g.window_sequence,g.window_started,g.dispatch_limit,
		m.tenant,m.weight,COALESCE(w.admitted,0),EXISTS(
			SELECT 1 FROM inference_reservations r WHERE r.tenant=m.tenant AND r.state='queued' AND r.expires_at>?)
		FROM scheduler_members own JOIN scheduler_groups g ON g.id=own.group_id
		JOIN scheduler_members m ON m.group_id=g.id LEFT JOIN scheduler_windows w
		ON (w.group_id,w.sequence,w.tenant)=(g.id,g.window_sequence,m.tenant)
		WHERE own.tenant=? ORDER BY m.tenant`, now, tenant)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var started *time.Time
	var share FairAdmission
	var candidates []shareCandidate
	for rows.Next() {
		var candidate shareCandidate
		if err := rows.Scan(&share.Group, &share.Window, &started, &share.Limit,
			&candidate.name, &candidate.weight, &candidate.grants, &candidate.backlog); err != nil {
			return nil, nil, err
		}
		share.Weights += candidate.weight
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil || len(candidates) == 0 {
		return nil, nil, err
	}
	active := started != nil && now.Before(started.Add(schedulerWindow))
	if !active {
		share.Window++
	}
	for _, candidate := range candidates {
		if candidate.name == tenant {
			share.Weight = candidate.weight
			if active {
				share.Admitted = candidate.grants
			}
			break
		}
	}
	share.Share = shareLimits(share.Limit, share.Window, candidates)[tenant]
	if active && !canGrant(tenant, share.Limit, share.Window, candidates) {
		next := started.Add(schedulerWindow)
		return &share, &next, nil
	}
	return &share, nil, nil
}
