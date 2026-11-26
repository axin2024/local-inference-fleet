package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type Weight struct {
	Pack    string `json:"pack"`
	Percent int    `json:"percent"`
}

type Route struct {
	Model      string    `json:"model"`
	Revision   uint64    `json:"revision"`
	Weights    []Weight  `json:"weights"`
	Actor      string    `json:"actor"`
	RollbackOf *uint64   `json:"rollback_of,omitempty"`
	Created    time.Time `json:"created_at"`
	Replayed   bool      `json:"replayed,omitempty"`
}

type Rollout struct {
	Expected uint64   `json:"expected_revision"`
	Weights  []Weight `json:"weights,omitempty"`
	Rollback uint64   `json:"rollback_revision,omitempty"`
	Key      string   `json:"request_key,omitempty"`
}

func (s *Store) PublishRoute(ctx context.Context, i Identity, model string, input Rollout) (Route, error) {
	if !i.Can("operator") {
		return Route{}, ErrDenied
	}
	if !warehouse.ValidID(model) || input.Expected >= 1<<62 || (input.Rollback != 0 && len(input.Weights) != 0) ||
		(input.Rollback == 0 && !validWeights(input.Weights)) || (input.Key != "" && !dedupeKey.MatchString(input.Key)) {
		return Route{}, ErrInvalid
	}
	input.Weights = append([]Weight(nil), input.Weights...)
	sort.Slice(input.Weights, func(a, b int) bool { return input.Weights[a].Pack < input.Weights[b].Pack })
	var digest string
	if input.Key != "" {
		encoded, err := json.Marshal(input)
		if err != nil {
			return Route{}, err
		}
		digest = warehouse.Digest(encoded)
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Route, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Route{}, err
		}
		if input.Key != "" {
			var revision uint64
			var priorDigest string
			err := tx.QueryRowContext(ctx, `SELECT revision,change_digest FROM route_versions WHERE tenant=? AND model=? AND actor=? AND request_key=?`,
				i.Tenant, model, i.Actor, input.Key).Scan(&revision, &priorDigest)
			if err == nil {
				if priorDigest != digest {
					return Route{}, fmt.Errorf("%w: route request key reused with a different revision or policy", ErrConflict)
				}
				result, err := fetchRoute(ctx, tx, i.Tenant, model, revision)
				result.Replayed = true
				return result, err
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return Route{}, err
			}
		}
		var current uint64
		err := tx.QueryRowContext(ctx, "SELECT revision FROM routes WHERE tenant=? AND model=?", i.Tenant, model).Scan(&current)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return Route{}, err
		}
		if current != input.Expected {
			return Route{}, ErrConflict
		}
		weights := input.Weights
		var source *uint64
		if input.Rollback != 0 {
			if input.Rollback >= current {
				return Route{}, ErrInvalid
			}
			prior, err := fetchRoute(ctx, tx, i.Tenant, model, input.Rollback)
			if err != nil {
				return Route{}, err
			}
			weights, source = prior.Weights, &input.Rollback
		}
		for _, target := range weights {
			var ready int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM instances p JOIN packs m ON (m.tenant,m.digest)=(p.tenant,p.pack)
				JOIN nodes n ON (n.tenant,n.id,n.epoch)=(p.tenant,p.node,p.node_epoch)
				WHERE p.tenant=? AND p.pack=? AND m.model=? AND p.state='ready' AND n.retired=FALSE
				AND n.last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6), INTERVAL ? SECOND)`,
				i.Tenant, target.Pack, model, int(HeartbeatTTL/time.Second)).Scan(&ready); err != nil {
				return Route{}, err
			}
			if ready == 0 {
				return Route{}, fmt.Errorf("%w: package %.12s has no ready instance", ErrUnavailable, target.Pack)
			}
		}
		encoded, err := json.Marshal(weights)
		if err != nil {
			return Route{}, err
		}
		next := current + 1
		_, err = tx.ExecContext(ctx, `INSERT INTO routes(tenant,model,revision) VALUES(?,?,?)
			ON DUPLICATE KEY UPDATE revision=?`, i.Tenant, model, next, next)
		if err != nil {
			return Route{}, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO route_versions(tenant,model,revision,weights,actor,rollback_of,request_key,change_digest)
			VALUES(?,?,?,?,?,?,NULLIF(?,''),NULLIF(?,''))`, i.Tenant, model, next, string(encoded), i.Actor, source, input.Key, digest)
		if err != nil {
			return Route{}, err
		}
		result, err := fetchRoute(ctx, tx, i.Tenant, model, next)
		if err != nil {
			return Route{}, err
		}
		return result, audit(ctx, tx, i, "route-published", model, result)
	})
}

func fetchRoute(ctx context.Context, q rowQueryer, tenant, model string, revision uint64) (Route, error) {
	var value Route
	var raw string
	value.Model = model
	var row *sql.Row
	if revision == 0 {
		row = q.QueryRowContext(ctx, `SELECT v.revision,v.weights,v.actor,v.rollback_of,v.created_at FROM routes r
			JOIN route_versions v ON (v.tenant,v.model,v.revision)=(r.tenant,r.model,r.revision) WHERE r.tenant=? AND r.model=?`, tenant, model)
	} else {
		row = q.QueryRowContext(ctx, `SELECT revision,weights,actor,rollback_of,created_at FROM route_versions
			WHERE tenant=? AND model=? AND revision=?`, tenant, model, revision)
	}
	if err := row.Scan(&value.Revision, &raw, &value.Actor, &value.RollbackOf, &value.Created); err != nil {
		return value, missing(err)
	}
	return value, json.Unmarshal([]byte(raw), &value.Weights)
}

func (s *Store) Route(ctx context.Context, i Identity, model string, revision uint64) (Route, error) {
	if !i.Can("operator") {
		return Route{}, ErrDenied
	}
	if !warehouse.ValidID(model) {
		return Route{}, ErrInvalid
	}
	return fetchRoute(ctx, s.db, i.Tenant, model, revision)
}

func validWeights(values []Weight) bool {
	if len(values) == 0 || len(values) > 10 {
		return false
	}
	seen := make(map[string]bool, len(values))
	total := 0
	for _, entry := range values {
		if !warehouse.ValidDigest(entry.Pack) || seen[entry.Pack] || entry.Percent < 1 || entry.Percent > 100 {
			return false
		}
		seen[entry.Pack] = true
		total += entry.Percent
	}
	return total == 100
}
