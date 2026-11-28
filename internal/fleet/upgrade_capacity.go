package fleet

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type RoutePoolCandidate struct {
	Pool        CapacityPool `json:"configuration"`
	RouteWeight int          `json:"legacy_percent"`
	Instances   []string     `json:"verified_instances"`
}

type RoutePoolPreview struct {
	Route        Route                `json:"legacy_route"`
	Candidates   []RoutePoolCandidate `json:"fixed_pools"`
	Blocked      []string             `json:"conflicts"`
	RequestCount int                  `json:"legacy_request_count"`
	PendingCount int                  `json:"pending_request_count"`
	Pending      []string             `json:"pending_request_ids"`
	Digest       string               `json:"preview_sha256"`
}

type RoutePoolInput struct {
	Domain string `json:"transfer_domain"`
	Digest string `json:"preview_sha256,omitempty"`
}

func (s *Store) RoutePools(ctx context.Context, i Identity, model string, input RoutePoolInput) (RoutePoolPreview, error) {
	if !i.Can("operator") || input.Digest != "" && !i.Can("admin") {
		return RoutePoolPreview{}, ErrDenied
	}
	if !warehouse.ValidID(model) || !warehouse.ValidID(input.Domain) || input.Digest != "" && !warehouse.ValidDigest(input.Digest) {
		return RoutePoolPreview{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (RoutePoolPreview, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return RoutePoolPreview{}, err
		}
		plan, err := previewRoutePools(ctx, tx, i.Tenant, model, input.Domain)
		if err != nil || input.Digest == "" {
			return plan, err
		}
		if len(plan.Blocked) > 0 || plan.Digest != input.Digest {
			return RoutePoolPreview{}, fmt.Errorf("%w: inspect current route and candidates before adopting", ErrConflict)
		}
		for _, candidate := range plan.Candidates {
			if err := savePool(ctx, tx, i, candidate.Pool); err != nil {
				return RoutePoolPreview{}, err
			}
			for _, id := range candidate.Instances {
				if _, err := tx.ExecContext(ctx, `INSERT INTO pool_instances(tenant,instance,pool,revision) VALUES(?,?,?,?)`,
					i.Tenant, id, candidate.Pool.Name, candidate.Pool.Revision); err != nil {
					return RoutePoolPreview{}, err
				}
			}
		}
		return plan, audit(ctx, tx, i, "legacy-route-pools-adopted", model, plan)
	})
}

func previewRoutePools(ctx context.Context, tx *sql.Tx, tenant, model, domain string) (RoutePoolPreview, error) {
	plan := RoutePoolPreview{Candidates: []RoutePoolCandidate{}, Blocked: []string{}, Pending: []string{}}
	var err error
	plan.Route, err = fetchRoute(ctx, tx, tenant, model, 0)
	if err != nil {
		return plan, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(state IN ('queued','bound')),0)
		FROM inference_requests q WHERE q.tenant=? AND q.model=?
		AND NOT EXISTS (SELECT 1 FROM inference_reservations r WHERE r.tenant=q.tenant AND r.request_id=q.id)`, tenant, model).
		Scan(&plan.RequestCount, &plan.PendingCount); err != nil {
		return plan, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id FROM inference_requests WHERE tenant=? AND model=?
		AND state IN ('queued','bound') AND NOT EXISTS (SELECT 1 FROM inference_reservations r WHERE r.tenant=? AND r.request_id=inference_requests.id)
		ORDER BY enqueued_at,id LIMIT 100`, tenant, model, tenant)
	if err != nil {
		return plan, err
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return plan, err
		}
		plan.Pending = append(plan.Pending, id)
	}
	if err := errors.Join(rows.Close(), rows.Err()); err != nil {
		return plan, err
	}
	for _, weight := range plan.Route.Weights {
		pack, err := packRow(ctx, tx, tenant, weight.Pack)
		if errors.Is(err, ErrMissing) {
			plan.Blocked = append(plan.Blocked, "missing-pack:"+weight.Pack)
			continue
		}
		if err != nil {
			return plan, err
		}
		candidates, blocked, err := routePoolCandidates(ctx, tx, tenant, model, domain, weight, pack.Manifest.MaxContext, pack.Manifest.Resources.CPUAllowed)
		if err != nil {
			return plan, err
		}
		plan.Candidates = append(plan.Candidates, candidates...)
		plan.Blocked = append(plan.Blocked, blocked...)
	}
	frozen, err := document([]any{plan.Route.Model, plan.Route.Revision, plan.Candidates, plan.Blocked})
	if err != nil {
		return plan, err
	}
	plan.Digest = warehouse.Digest([]byte(frozen))
	return plan, nil
}

func routePoolCandidates(ctx context.Context, tx *sql.Tx, tenant, model, domain string, weight Weight, contextSize int, cpu bool) ([]RoutePoolCandidate, []string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT i.id,i.node,n.engine,COALESCE(p.pool,'') FROM instances i
		JOIN nodes n ON (n.tenant,n.id,n.epoch)=(i.tenant,i.node,i.node_epoch)
		LEFT JOIN pool_instances p ON (p.tenant,p.instance)=(i.tenant,i.id)
		WHERE i.tenant=? AND i.pack=? AND i.state='ready' AND NOT n.retired AND n.last_heartbeat>?
		ORDER BY n.engine,i.node,i.id LIMIT 257`, tenant, weight.Pack, time.Now().UTC().Add(-HeartbeatTTL))
	if err != nil {
		return nil, nil, err
	}
	var candidates []RoutePoolCandidate
	var blocked []string
	count := 0
	for rows.Next() {
		var id, node, engine, mapped string
		if err := rows.Scan(&id, &node, &engine, &mapped); err != nil {
			rows.Close()
			return nil, nil, err
		}
		count++
		if mapped != "" || engine == "" {
			blocked = append(blocked, "instance-unavailable:"+id)
			continue
		}
		if len(candidates) == 0 || candidates[len(candidates)-1].Pool.Engine != engine {
			name := "legacy-" + warehouse.Digest([]byte(strings.Join([]string{model, weight.Pack, engine}, "\x00")))[:24]
			candidates = append(candidates, RoutePoolCandidate{RouteWeight: weight.Percent, Pool: CapacityPool{
				Name: name, Revision: 1, Model: model, Pack: weight.Pack, Engine: engine, Domain: domain, AllowCPU: cpu,
				WindowMS: 2000, CooldownMS: 6000, MaxContext: contextSize, Slots: 1, Tariff: Tariff{Revision: 1},
			}})
		}
		last := &candidates[len(candidates)-1]
		if last.Pool.Max == 32 || last.Pool.Max > 0 && node == last.Pool.Nodes[last.Pool.Max-1] {
			blocked = append(blocked, "replica-cardinality:"+id)
			continue
		}
		last.Pool.Nodes = append(last.Pool.Nodes, node)
		last.Pool.Max++
		last.Pool.Min++
		last.Instances = append(last.Instances, id)
	}
	if err := errors.Join(rows.Close(), rows.Err()); err != nil {
		return nil, nil, err
	}
	if len(candidates) == 0 || count > 256 {
		blocked = append(blocked, "no-complete-mapping:"+weight.Pack)
	}
	for _, candidate := range candidates {
		_, err := fetchPool(ctx, tx, tenant, candidate.Pool.Name, 0)
		if err == nil {
			blocked = append(blocked, "pool-name-in-use:"+candidate.Pool.Name)
		} else if !errors.Is(err, ErrMissing) {
			return nil, nil, err
		}
	}
	return candidates, blocked, nil
}
