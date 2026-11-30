package fleet

import (
	"context"
	"encoding/json"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type CapacityOverview struct {
	Pools        []CapacityPool    `json:"pools"`
	Classes      []ServiceClass    `json:"service_classes"`
	Profiles     []CapacityProfile `json:"profiles"`
	Evaluations  []Evaluation      `json:"evaluations"`
	Windows      []ScalingWindow   `json:"windows"`
	Actions      []ScalingAction   `json:"actions"`
	Reservations []Reservation     `json:"recent_reservations"`
	Outstanding  int               `json:"outstanding_reservations"`
}

func documents[T any](ctx context.Context, s *Store, query, tenant string) ([]T, error) {
	rows, err := s.db.QueryContext(ctx, query, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := []T{}
	for rows.Next() {
		v, err := readDocument[T](rows)
		if err != nil {
			return nil, err
		}
		values = append(values, v)
	}
	return values, rows.Err()
}

func (s *Store) CapacityOverview(ctx context.Context, i Identity) (CapacityOverview, error) {
	result := CapacityOverview{Evaluations: []Evaluation{}, Windows: []ScalingWindow{}, Actions: []ScalingAction{}, Reservations: []Reservation{}}
	if !i.Can("operator") {
		return result, ErrDenied
	}
	var err error
	result.Pools, err = documents[CapacityPool](ctx, s, `SELECT v.specification FROM capacity_pools p
		JOIN capacity_pool_versions v ON (v.tenant,v.pool,v.revision)=(p.tenant,p.name,p.revision) WHERE p.tenant=? ORDER BY p.name`, i.Tenant)
	if err != nil {
		return result, err
	}
	result.Classes, err = documents[ServiceClass](ctx, s, `SELECT v.specification FROM service_classes c
		JOIN service_class_versions v ON (v.tenant,v.service_class,v.revision)=(c.tenant,c.name,c.revision) WHERE c.tenant=? ORDER BY c.name`, i.Tenant)
	if err != nil {
		return result, err
	}
	result.Profiles, err = documents[CapacityProfile](ctx, s, `SELECT report FROM capacity_profiles WHERE tenant=? ORDER BY created_at DESC,id LIMIT 100`, i.Tenant)
	if err != nil {
		return result, err
	}
	result.Evaluations, err = s.capacityEvaluations(ctx, i.Tenant)
	if err != nil {
		return result, err
	}
	result.Windows, err = s.capacityWindows(ctx, i.Tenant)
	if err != nil {
		return result, err
	}
	result.Actions, err = s.capacityActions(ctx, i.Tenant)
	if err != nil {
		return result, err
	}
	result.Reservations, err = s.capacityReservations(ctx, i)
	if err != nil {
		return result, err
	}
	err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inference_reservations WHERE tenant=? AND state IN ('reserved','queued','running')`,
		i.Tenant).Scan(&result.Outstanding)
	return result, err
}

func (s *Store) capacityEvaluations(ctx context.Context, tenant string) ([]Evaluation, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT report,revoked_at FROM substitution_evaluations WHERE tenant=? ORDER BY approved_at DESC,id LIMIT 100`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := []Evaluation{}
	for rows.Next() {
		var e Evaluation
		var raw []byte
		if err := rows.Scan(&raw, &e.RevokedAt); err != nil {
			return nil, err
		}
		revoked := e.RevokedAt
		if err := json.Unmarshal(raw, &e); err != nil {
			return nil, err
		}
		e.RevokedAt = revoked
		values = append(values, e)
	}
	return values, rows.Err()
}

func (s *Store) capacityWindows(ctx context.Context, tenant string) ([]ScalingWindow, error) {
	return s.readScalingWindows(ctx, `WHERE tenant=? ORDER BY window_start DESC,pool LIMIT 128`, tenant)
}

func (s *Store) CapacityWindows(ctx context.Context, i Identity, pool string, from, until time.Time) ([]ScalingWindow, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	if !warehouse.ValidID(pool) || from.IsZero() || !until.After(from) || until.Sub(from) > 30*time.Minute {
		return nil, ErrInvalid
	}
	if _, err := fetchPool(ctx, s.db, i.Tenant, pool, 0); err != nil {
		return nil, err
	}
	return s.readScalingWindows(ctx, `WHERE tenant=? AND pool=? AND window_start>=? AND window_start<? ORDER BY window_start`,
		i.Tenant, pool, from.UTC(), until.UTC())
}

func (s *Store) readScalingWindows(ctx context.Context, where string, args ...any) ([]ScalingWindow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT pool,revision,window_start,ready_replicas,warming_replicas,pending,active,
		target_ttft_ms,observed_ttft_ms FROM scaling_windows `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := []ScalingWindow{}
	for rows.Next() {
		var w ScalingWindow
		if err := rows.Scan(&w.Pool, &w.Revision, &w.Time, &w.Ready, &w.Warming, &w.Pending, &w.Active, &w.TargetTTFT, &w.Observed); err != nil {
			return nil, err
		}
		values = append(values, w)
	}
	return values, rows.Err()
}

func (s *Store) capacityActions(ctx context.Context, tenant string) ([]ScalingAction, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT a.sequence,a.pool,a.revision,COALESCE(a.instance,''),a.action,a.reason,a.created_at,
		i.probe_ms,TIMESTAMPDIFF(MICROSECOND,i.created_at,i.ready_at) DIV 1000,COALESCE(i.state,''),COALESCE(i.failure,''),
		COALESCE(i.node,''),i.created_at,i.ready_at,p.specification->>'$.min_replicas',p.specification->>'$.max_replicas',a.snapshot
		FROM scaling_actions a JOIN capacity_pool_versions p ON (p.tenant,p.pool,p.revision)=(a.tenant,a.pool,a.revision)
		LEFT JOIN instances i ON (i.tenant,i.id)=(a.tenant,a.instance)
		WHERE a.tenant=? ORDER BY a.created_at DESC,a.pool,a.sequence DESC LIMIT 128`, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := []ScalingAction{}
	for rows.Next() {
		var a ScalingAction
		var raw []byte
		if err := rows.Scan(&a.ID, &a.Pool, &a.Revision, &a.Instance, &a.Action, &a.Reason, &a.Time,
			&a.ProbeMS, &a.WarmMS, &a.State, &a.Failure, &a.Node, &a.Started, &a.ReadyAt, &a.Min, &a.Max, &raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &a.Window); err != nil {
			return nil, err
		}
		values = append(values, a)
	}
	return values, rows.Err()
}

func (s *Store) capacityReservations(ctx context.Context, i Identity) ([]Reservation, error) {
	query, args := "SELECT "+reservationColumns+" FROM inference_reservations r WHERE r.tenant=?", []any{i.Tenant}
	if i.Role == "operator" {
		query += " AND " + applicationActorFilter
		args = append(args, i.Actor)
	}
	rows, err := s.db.QueryContext(ctx, query+" ORDER BY r.created_at DESC,r.id LIMIT 100", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := []Reservation{}
	for rows.Next() {
		v, err := scanReservation(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, v)
	}
	return values, rows.Err()
}
