package fleet

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"
)

type ScalingWindow struct {
	Pool       string    `json:"pool"`
	Revision   uint64    `json:"pool_revision"`
	Time       time.Time `json:"window_start"`
	Ready      int       `json:"ready_replicas"`
	Warming    int       `json:"warming_replicas"`
	Pending    int       `json:"pending"`
	Active     int       `json:"active"`
	TargetTTFT *int      `json:"target_ttft_ms"`
	Observed   *int      `json:"observed_ttft_ms"`
}

type ScalingAction struct {
	ID       uint64        `json:"scaling_id"`
	Pool     string        `json:"pool"`
	Revision uint64        `json:"pool_revision"`
	Instance string        `json:"instance_id,omitempty"`
	Action   string        `json:"action"`
	Reason   string        `json:"reason"`
	Time     time.Time     `json:"created_at"`
	ProbeMS  *int          `json:"probe_ms"`
	WarmMS   *int64        `json:"warmup_ms"`
	State    string        `json:"instance_state,omitempty"`
	Failure  string        `json:"instance_failure,omitempty"`
	Node     string        `json:"instance_node,omitempty"`
	Started  *time.Time    `json:"instance_created_at,omitempty"`
	ReadyAt  *time.Time    `json:"instance_ready_at,omitempty"`
	Min      int           `json:"min_replicas"`
	Max      int           `json:"max_replicas"`
	Window   ScalingWindow `json:"window"`
}

type scaleState struct {
	last     *time.Time
	next     *time.Time
	overload int
	idle     int
	sequence uint64
}

type replica struct {
	id     string
	node   string
	state  string
	awake  bool
	active int
}

func (s *Store) ReconcilePools(ctx context.Context, now time.Time) error {
	rows, err := s.db.QueryContext(ctx, `SELECT tenant,pool FROM scaling_state
		WHERE last_window IS NULL OR last_window<=DATE_SUB(?,INTERVAL 1 SECOND)
		ORDER BY last_window,tenant,pool LIMIT 250`, now)
	if err != nil {
		return err
	}
	type poolKey struct{ tenant, pool string }
	var keys []poolKey
	for rows.Next() {
		var key poolKey
		if err := rows.Scan(&key.tenant, &key.pool); err != nil {
			rows.Close()
			return err
		}
		keys = append(keys, key)
	}
	if err := errors.Join(rows.Close(), rows.Err()); err != nil {
		return err
	}
	var issues []error
	for _, key := range keys {
		if ctx.Err() != nil {
			return errors.Join(append(issues, ctx.Err())...)
		}
		_, err := transaction(ctx, s, func(tx *sql.Tx) (struct{}, error) {
			return struct{}{}, reconcilePool(ctx, tx, key.tenant, key.pool, now.UTC())
		})
		if err != nil {
			issues = append(issues, err)
		}
	}
	return errors.Join(issues...)
}

func reconcilePool(ctx context.Context, tx *sql.Tx, tenant, name string, now time.Time) error {
	if _, _, err := lockTenant(ctx, tx, tenant); err != nil {
		return err
	}
	pool, err := fetchPool(ctx, tx, tenant, name, 0)
	if err != nil {
		return err
	}
	var state scaleState
	err = tx.QueryRowContext(ctx, `SELECT last_window,next_change,overload_windows,idle_windows,sequence FROM scaling_state
		WHERE tenant=? AND pool=?`, tenant, name).Scan(&state.last, &state.next, &state.overload, &state.idle, &state.sequence)
	if err != nil {
		return err
	}
	interval := time.Duration(pool.WindowMS) * time.Millisecond
	if state.last != nil && now.Before(state.last.Add(interval)) {
		return nil
	}
	if state.last != nil && now.After(state.last.Add(2*interval)) {
		state.overload, state.idle = 0, 0
	}
	window, replicas, err := samplePool(ctx, tx, tenant, pool, now, interval)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO scaling_windows(tenant,pool,window_start,revision,ready_replicas,warming_replicas,
		pending,active,target_ttft_ms,observed_ttft_ms) VALUES(?,?,?,?,?,?,?,?,?,?)`, tenant, name, now, pool.Revision,
		window.Ready, window.Warming, window.Pending, window.Active, window.TargetTTFT, window.Observed); err != nil {
		return err
	}
	if window.Pending > 0 || (window.Active >= max(1, window.Ready*pool.Slots) &&
		window.TargetTTFT != nil && window.Observed != nil && *window.Observed > *window.TargetTTFT) {
		state.overload++
	} else {
		state.overload = 0
	}
	if window.Pending == 0 && window.Active == 0 {
		state.idle++
	} else {
		state.idle = 0
	}
	action, reason, instance, err := scalePool(ctx, tx, tenant, pool, state, window, replicas, now)
	if err != nil {
		return err
	}
	if action != "" {
		state.sequence++
		state.overload, state.idle = 0, 0
		next := now.Add(time.Duration(pool.CooldownMS) * time.Millisecond)
		state.next = &next
		encoded, err := document(window)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO scaling_actions(tenant,pool,sequence,revision,instance,action,reason,snapshot)
			VALUES(?,?,?,?,NULLIF(?,''),?,?,?)`, tenant, name, state.sequence, pool.Revision, instance, action, reason, encoded); err != nil {
			return err
		}
		identity := Identity{Tenant: tenant, Actor: "fleet-controller"}
		if err := audit(ctx, tx, identity, "pool-"+action, name,
			map[string]any{"scaling_id": state.sequence, "reason": reason, "instance_id": instance}); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE scaling_state SET last_window=?,next_change=?,overload_windows=?,idle_windows=?,sequence=?
		WHERE tenant=? AND pool=?`, now, state.next, state.overload, state.idle, state.sequence, tenant, name)
	return err
}

func samplePool(ctx context.Context, tx *sql.Tx, tenant string, p CapacityPool, now time.Time, interval time.Duration) (ScalingWindow, []replica, error) {
	w := ScalingWindow{Pool: p.Name, Revision: p.Revision, Time: now}
	rows, err := tx.QueryContext(ctx, `SELECT i.id,i.node,i.state,NOT n.retired AND COALESCE(n.last_heartbeat>?,FALSE)
		AND i.node_epoch=n.epoch,i.used_slots FROM pool_instances x JOIN instances i ON (i.tenant,i.id)=(x.tenant,x.instance)
		JOIN nodes n ON (n.tenant,n.id)=(i.tenant,i.node) WHERE x.tenant=? AND x.pool=?
		AND i.state NOT IN ('failed','evicted') ORDER BY i.created_at DESC,i.id`, now.Add(-HeartbeatTTL), tenant, p.Name)
	if err != nil {
		return w, nil, err
	}
	var replicas []replica
	for rows.Next() {
		var r replica
		if err := rows.Scan(&r.id, &r.node, &r.state, &r.awake, &r.active); err != nil {
			rows.Close()
			return w, nil, err
		}
		replicas = append(replicas, r)
		w.Active += r.active
		if r.awake {
			switch r.state {
			case "ready":
				w.Ready++
			case "pending", "fetching", "loading":
				w.Warming++
			}
		}
	}
	if err := errors.Join(rows.Close(), rows.Err()); err != nil {
		return w, nil, err
	}
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*),MIN(CAST(JSON_UNQUOTE(JSON_EXTRACT(v.specification,'$.target_ttft_ms')) AS UNSIGNED))
		FROM inference_reservations r JOIN service_class_versions v ON (v.tenant,v.service_class,v.revision)=(r.tenant,r.service_class,r.class_revision)
		WHERE r.tenant=? AND r.pool=? AND r.state='queued' AND r.expires_at>? AND r.switch_after>?`, tenant, p.Name, now, now).
		Scan(&w.Pending, &w.TargetTTFT)
	if err != nil {
		return w, nil, err
	}
	err = tx.QueryRowContext(ctx, `SELECT CAST(AVG(q.first_token_ms+GREATEST(TIMESTAMPDIFF(MICROSECOND,q.enqueued_at,q.bound_at),0)/1000) AS UNSIGNED)
		FROM inference_reservations r JOIN inference_requests q ON (q.tenant,q.id)=(r.tenant,r.request_id)
		WHERE r.tenant=? AND r.actual_pool=? AND q.bound_at>=? AND q.first_token_ms IS NOT NULL`, tenant, p.Name, now.Add(-interval)).Scan(&w.Observed)
	return w, replicas, err
}

func scalePool(ctx context.Context, tx *sql.Tx, tenant string, p CapacityPool, state scaleState, w ScalingWindow,
	replicas []replica, now time.Time) (action, reason, instance string, err error) {
	if state.sequence > 0 {
		var failed string
		err = tx.QueryRowContext(ctx, `SELECT COALESCE(i.id,'') FROM scaling_actions a LEFT JOIN instances i ON
			(i.tenant,i.id)=(a.tenant,a.instance) AND i.state='failed' WHERE a.tenant=? AND a.pool=? AND a.sequence=? AND a.action='expand'`,
			tenant, p.Name, state.sequence).Scan(&failed)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", "", "", err
		}
		if failed != "" {
			return "backoff", "replica-start-failed", failed, nil
		}
	}
	for _, r := range replicas {
		if (r.state == "ready" || r.state == "loading" || r.state == "fetching" || r.state == "pending") &&
			(!r.awake || !slices.Contains(p.Nodes, r.node)) {
			if _, err := tx.ExecContext(ctx, `UPDATE instances SET state='draining' WHERE tenant=? AND id=?`, tenant, r.id); err != nil {
				return "", "", "", err
			}
			return "drain", "node-unavailable-or-removed", r.id, nil
		}
	}
	if state.next != nil && now.Before(*state.next) {
		return "", "", "", nil
	}
	overLimit := w.Ready+w.Warming > p.Max
	if overLimit || (state.idle >= 2 && w.Ready > p.Min && w.Warming == 0) {
		for _, r := range replicas {
			if r.state == "ready" && r.active == 0 {
				if _, err := tx.ExecContext(ctx, `UPDATE instances SET state='draining' WHERE tenant=? AND id=?`, tenant, r.id); err != nil {
					return "", "", "", err
				}
				if overLimit {
					return "drain", "replica-limit", r.id, nil
				}
				return "drain", "idle-windows", r.id, nil
			}
		}
	}
	if w.Ready+w.Warming >= p.Max || (w.Ready+w.Warming >= p.Min && (state.overload < 2 || w.Warming > 0)) {
		return "", "", "", nil
	}
	identity := Identity{Tenant: tenant, Actor: "fleet-controller"}
	for _, node := range p.Nodes {
		deployed, err := addReplica(ctx, tx, identity, p, node, now)
		if errors.Is(err, ErrCapacity) || errors.Is(err, ErrUnavailable) || errors.Is(err, ErrConflict) {
			continue
		}
		if err != nil {
			return "", "", "", err
		}
		if deployed != "" {
			reason = "consecutive-overload"
			if w.Ready+w.Warming < p.Min {
				reason = "minimum-replicas"
			}
			return "expand", reason, deployed, nil
		}
	}
	return "backoff", "no-compatible-node-capacity", "", nil
}

func addReplica(ctx context.Context, tx *sql.Tx, i Identity, p CapacityPool, node string, now time.Time) (string, error) {
	var epoch uint64
	var device string
	err := tx.QueryRowContext(ctx, `SELECT epoch,device FROM nodes WHERE tenant=? AND id=? AND NOT retired
		AND engine=? AND last_heartbeat>?`, i.Tenant, node, p.Engine, now.Add(-HeartbeatTTL)).Scan(&epoch, &device)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrUnavailable
	}
	if err != nil {
		return "", err
	}
	if p.Profile != "" {
		profile, err := fetchProfile(ctx, tx, i.Tenant, p.Profile)
		if err != nil {
			return "", err
		}
		if device != profile.Device {
			return "", ErrUnavailable
		}
	}
	var id, state, attached string
	var updated time.Time
	err = tx.QueryRowContext(ctx, `SELECT i.id,i.state,COALESCE(x.pool,''),i.updated_at FROM instances i
		LEFT JOIN pool_instances x ON (x.tenant,x.instance)=(i.tenant,i.id) WHERE i.tenant=? AND i.node=? AND i.node_epoch=?
		AND i.pack=? ORDER BY i.created_at DESC,i.id DESC LIMIT 1`, i.Tenant, node, epoch, p.Pack).Scan(&id, &state, &attached, &updated)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if attached != "" && state != "failed" && state != "evicted" || state == "draining" || state == "evicting" {
		return "", ErrConflict
	}
	if state == "failed" && now.Before(updated.Add(2*time.Duration(p.CooldownMS)*time.Millisecond)) {
		return "", ErrUnavailable
	}
	value, err := deployLocked(ctx, tx, i, Deployment{Node: node, Pack: p.Pack, Epoch: epoch, Engine: p.Engine, AllowCPU: p.AllowCPU, RetryOf: id})
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO pool_instances(tenant,instance,pool,revision) VALUES(?,?,?,?)`, i.Tenant, value.ID, p.Name, p.Revision)
	return value.ID, err
}
