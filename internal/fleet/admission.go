package fleet

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

var dedupeKey = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,95}$`)

type Submission struct {
	Deduplication string
	Digest        string
	Model         string
	Version       string
	Context       int
	MaxTokens     int
	Streaming     bool
	Timeout       time.Duration
}

type Request struct {
	ID             string     `json:"id"`
	Actor          string     `json:"actor"`
	Key            string     `json:"request_key"`
	Model          string     `json:"model"`
	Version        string     `json:"requested_version,omitempty"`
	Context        int        `json:"context_tokens"`
	MaxTokens      int        `json:"max_tokens"`
	Streaming      bool       `json:"streaming"`
	State          string     `json:"state"`
	Deadline       time.Time  `json:"deadline"`
	Route          *uint64    `json:"route_revision,omitempty"`
	Instance       string     `json:"instance,omitempty"`
	Pack           string     `json:"pack,omitempty"`
	Node           string     `json:"node,omitempty"`
	Epoch          *uint64    `json:"node_epoch,omitempty"`
	FirstMS        *int64     `json:"first_token_ms"`
	Generated      *int64     `json:"generated_tokens"`
	Prompt         *int64     `json:"prompt_tokens"`
	OutputBytes    *int64     `json:"output_bytes"`
	Failure        string     `json:"error_kind,omitempty"`
	Enqueued       time.Time  `json:"enqueued_at"`
	Bound          *time.Time `json:"bound_at,omitempty"`
	End            *time.Time `json:"ended_at,omitempty"`
	Attempt        *Attempt   `json:"attempt,omitempty"`
	QueueMS        *int64     `json:"queue_ms"`
	ExecutionMS    *int64     `json:"execution_ms"`
	GenerationMS   *int64     `json:"generation_ms"`
	Replayed       bool       `json:"replayed,omitempty"`
	inputDigest    string
	reservedMemory int64
}

type Attempt struct {
	Version   string  `json:"model_version"`
	Execution string  `json:"execution"`
	Engine    *string `json:"engine_ref"`
}

const requestSelect = `SELECT r.id,r.actor,r.dedupe_key,r.input_digest,r.model,r.requested_version,r.context_tokens,r.max_tokens,r.streaming,r.state,r.deadline,
	r.route_revision,COALESCE(r.instance,''),COALESCE(r.pack,''),COALESCE(r.node,''),r.node_epoch,r.reserved_kv,r.first_token_ms,
	r.generated_tokens,r.prompt_tokens,r.output_bytes,COALESCE(r.error_kind,''),r.enqueued_at,r.bound_at,r.ended_at,
	COALESCE(a.model_version,''),COALESCE(a.execution,''),a.engine_ref FROM inference_requests r
	LEFT JOIN inference_attempts a ON (a.tenant,a.request_id)=(r.tenant,r.id)`

func scanRequest(row scanner) (Request, error) {
	var result Request
	var attempt Attempt
	err := row.Scan(&result.ID, &result.Actor, &result.Key, &result.inputDigest, &result.Model, &result.Version, &result.Context,
		&result.MaxTokens, &result.Streaming, &result.State, &result.Deadline, &result.Route, &result.Instance, &result.Pack,
		&result.Node, &result.Epoch, &result.reservedMemory, &result.FirstMS, &result.Generated, &result.Prompt,
		&result.OutputBytes, &result.Failure, &result.Enqueued, &result.Bound, &result.End, &attempt.Version, &attempt.Execution, &attempt.Engine)
	if attempt.Version != "" {
		result.Attempt = &attempt
	}
	if result.Bound != nil {
		queue := result.Bound.Sub(result.Enqueued).Milliseconds()
		result.QueueMS = &queue
		if result.End != nil {
			elapsed := result.End.Sub(*result.Bound).Milliseconds()
			result.ExecutionMS = &elapsed
			if result.FirstMS != nil {
				generation := max(elapsed-*result.FirstMS, 0)
				result.GenerationMS = &generation
			}
		}
	} else if result.End != nil {
		queue := result.End.Sub(result.Enqueued).Milliseconds()
		result.QueueMS = &queue
	}
	return result, missing(err)
}

func getRequest(ctx context.Context, q rowQueryer, tenant, id string) (Request, error) {
	return scanRequest(q.QueryRowContext(ctx, requestSelect+" WHERE r.tenant=? AND r.id=?", tenant, id))
}

func (s *Store) Request(ctx context.Context, i Identity, id string) (Request, error) {
	if !i.Can("operator", "application") {
		return Request{}, ErrDenied
	}
	if !instanceID.MatchString(id) {
		return Request{}, ErrMissing
	}
	value, err := getRequest(ctx, s.db, i.Tenant, id)
	if err == nil && i.Role == "application" && value.Actor != i.Actor {
		return Request{}, ErrMissing
	}
	return value, err
}

func (s *Store) Enqueue(ctx context.Context, i Identity, x Submission) (Request, error) {
	if !i.Can("application") {
		return Request{}, ErrDenied
	}
	if !warehouse.ValidDigest(x.Digest) || !dedupeKey.MatchString(x.Deduplication) || !warehouse.ValidID(x.Model) ||
		(x.Version != "" && !warehouse.ValidID(x.Version)) || x.Context < 1 || x.Context > 262144 || x.MaxTokens < 1 ||
		x.MaxTokens > 8192 || x.Timeout < 2*time.Second || x.Timeout > 180*time.Second {
		return Request{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Request, error) {
		_, quota, err := lockTenant(ctx, tx, i.Tenant)
		if err != nil {
			return Request{}, err
		}
		prior, err := scanRequest(tx.QueryRowContext(ctx, requestSelect+` WHERE r.tenant=? AND r.actor=? AND r.dedupe_key=?`,
			i.Tenant, i.Actor, x.Deduplication))
		if err == nil {
			if prior.inputDigest != x.Digest {
				return Request{}, fmt.Errorf("%w: request key reused with different input", ErrConflict)
			}
			prior.Replayed = true
			return prior, nil
		}
		if !errors.Is(err, ErrMissing) {
			return Request{}, err
		}
		var pending int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM inference_requests WHERE tenant=? AND state='queued'
			AND deadline>UTC_TIMESTAMP(6)`, i.Tenant).Scan(&pending); err != nil {
			return Request{}, err
		}
		if pending >= quota {
			return Request{}, fmt.Errorf("%w: queue quota", ErrCapacity)
		}
		route, err := fetchRoute(ctx, tx, i.Tenant, x.Model, 0)
		if err != nil {
			return Request{}, err
		}
		var candidate string
		if x.Version != "" {
			err := tx.QueryRowContext(ctx, "SELECT digest FROM packs WHERE tenant=? AND model=? AND version=?", i.Tenant, x.Model, x.Version).Scan(&candidate)
			if err != nil {
				return Request{}, missing(err)
			}
		} else {
			candidate = chooseWeight(route.Weights, i.Actor+"\x00"+x.Deduplication)
		}
		pack, err := packRow(ctx, tx, i.Tenant, candidate)
		if err != nil {
			return Request{}, err
		}
		if x.Context+x.MaxTokens > pack.Manifest.MaxContext {
			return Request{}, fmt.Errorf("%w: allowed %d tokens", ErrContext, pack.Manifest.MaxContext)
		}
		id := randomHex(16)
		_, err = tx.ExecContext(ctx, `INSERT INTO inference_requests(tenant,id,actor,dedupe_key,input_digest,model,requested_version,
			context_tokens,max_tokens,streaming,state,deadline,route_revision,pack)
			VALUES(?,?,?,?,?,?,?,?,?,?,'queued',DATE_ADD(UTC_TIMESTAMP(6),INTERVAL ? MICROSECOND),?,?)`,
			i.Tenant, id, i.Actor, x.Deduplication, x.Digest, x.Model, x.Version, x.Context, x.MaxTokens, x.Streaming,
			x.Timeout.Microseconds(), route.Revision, candidate)
		if err != nil {
			return Request{}, err
		}
		return getRequest(ctx, tx, i.Tenant, id)
	})
}

func chooseWeight(weights []Weight, key string) string {
	sum := sha256.Sum256([]byte(key))
	bucket := int(binary.BigEndian.Uint32(sum[:4]) % 100)
	for _, entry := range weights {
		if bucket < entry.Percent {
			return entry.Pack
		}
		bucket -= entry.Percent
	}
	return ""
}

type Assignment struct {
	Request
	ActualVersion string `json:"actual_version"`
	Endpoint      string `json:"-"`
}

func (s *Store) Bind(ctx context.Context, i Identity, id string) (Assignment, error) {
	if !i.Can("application") || !instanceID.MatchString(id) {
		return Assignment{}, ErrDenied
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Assignment, error) {
		quota, _, err := lockTenant(ctx, tx, i.Tenant)
		if err != nil {
			return Assignment{}, err
		}
		value, err := getRequest(ctx, tx, i.Tenant, id)
		if err != nil || value.Actor != i.Actor || value.State != "queued" || !time.Now().Before(value.Deadline) {
			if err == nil {
				err = ErrConflict
			}
			return Assignment{}, err
		}
		var active, earlier int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM inference_requests WHERE tenant=? AND state='bound'`, i.Tenant).Scan(&active); err != nil {
			return Assignment{}, err
		}
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM inference_requests WHERE tenant=? AND pack=? AND state='queued' AND deadline>UTC_TIMESTAMP(6)
			AND (enqueued_at<? OR (enqueued_at=? AND id<?))`, i.Tenant, value.Pack, value.Enqueued, value.Enqueued, id).Scan(&earlier); err != nil {
			return Assignment{}, err
		}
		if active >= quota || earlier > 0 {
			return Assignment{}, ErrCapacity
		}
		candidates, err := readyTargets(ctx, tx, i.Tenant, value.Pack, id)
		if err != nil {
			return Assignment{}, err
		}
		if len(candidates) == 0 {
			return Assignment{}, ErrUnavailable
		}
		for _, target := range candidates {
			if target.Active >= target.Slots {
				continue
			}
			need := int64(value.Context+value.MaxTokens) * target.KVPerToken
			ram, vram, err := usedMemory(ctx, tx, i.Tenant, target.Node, target.Epoch)
			if err != nil {
				return Assignment{}, err
			}
			if (target.Execution == "cpu" && ram > target.RAM-need) || (target.Execution == "cuda" && vram > target.VRAM-need) {
				continue
			}
			_, err = tx.ExecContext(ctx, `UPDATE instances SET used_slots=used_slots+1,active_kv=active_kv+? WHERE tenant=? AND id=?`,
				need, i.Tenant, target.ID)
			if err != nil {
				return Assignment{}, err
			}
			_, err = tx.ExecContext(ctx, `UPDATE inference_requests SET state='bound',bound_at=UTC_TIMESTAMP(6),
				instance=?,node=?,node_epoch=?,reserved_kv=? WHERE tenant=? AND id=?`, target.ID, target.Node, target.Epoch, need, i.Tenant, value.ID)
			if err != nil {
				return Assignment{}, err
			}
			_, err = tx.ExecContext(ctx, `INSERT INTO inference_attempts(tenant,request_id,model_version,execution,engine_ref)
				VALUES(?,?,?,?,?)`, i.Tenant, id, target.Version, target.Execution, target.Engine)
			if err != nil {
				return Assignment{}, err
			}
			result, err := getRequest(ctx, tx, i.Tenant, id)
			if err != nil {
				return Assignment{}, err
			}
			return Assignment{Request: result, ActualVersion: target.Version, Endpoint: target.Endpoint}, nil
		}
		return Assignment{}, ErrCapacity
	})
}

type target struct {
	ID         string
	Node       string
	Epoch      uint64
	Execution  string
	Slots      int
	Active     int
	KVPerToken int64
	RAM        int64
	VRAM       int64
	Version    string
	Engine     *string
	Endpoint   string
}

func readyTargets(ctx context.Context, tx *sql.Tx, tenant, pack, requestID string) ([]target, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.id,p.node,p.node_epoch,p.execution,p.slots,p.used_slots,p.kv_per_token,
		n.ram_bytes,n.vram_bytes,m.version,p.engine_ref,n.endpoint FROM instances p JOIN nodes n ON (n.tenant,n.id,n.epoch)=(p.tenant,p.node,p.node_epoch)
		JOIN packs m ON (m.tenant,m.digest)=(p.tenant,p.pack) WHERE p.tenant=? AND p.pack=? AND p.state='ready'
		AND n.retired=FALSE AND n.last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6),INTERVAL ? SECOND)
		ORDER BY p.used_slots ASC,SHA2(CONCAT(CONVERT(? USING ascii),p.id),256) LIMIT 256`, tenant, pack, int(HeartbeatTTL/time.Second), requestID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]target, 0)
	for rows.Next() {
		var t target
		if err := rows.Scan(&t.ID, &t.Node, &t.Epoch, &t.Execution, &t.Slots, &t.Active, &t.KVPerToken, &t.RAM, &t.VRAM, &t.Version, &t.Engine, &t.Endpoint); err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

type Completion struct {
	State       string
	Failure     string
	FirstMS     *int64
	Generated   *int64
	Prompt      *int64
	OutputBytes *int64
}

func (s *Store) MarkFirstToken(ctx context.Context, tenant, id string, millis int64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE inference_requests SET first_token_ms=COALESCE(first_token_ms,?)
		WHERE tenant=? AND id=? AND state='bound'`, millis, tenant, id)
	return err
}

func (s *Store) Finish(ctx context.Context, tenant, id string, done Completion) (Request, error) {
	switch done.State {
	case "completed", "failed", "partial", "cancelled":
	default:
		return Request{}, ErrInvalid
	}
	if len(done.Failure) > 64 || !plainASCII(done.Failure) {
		return Request{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Request, error) {
		if _, _, err := lockTenant(ctx, tx, tenant); err != nil {
			return Request{}, err
		}
		value, err := getRequest(ctx, tx, tenant, id)
		if err != nil || (value.State != "queued" && value.State != "bound") {
			return value, err
		}
		if value.State == "bound" {
			result, err := tx.ExecContext(ctx, `UPDATE instances SET used_slots=used_slots-1,active_kv=active_kv-?
				WHERE tenant=? AND id=? AND used_slots>0 AND active_kv>=?`, value.reservedMemory, tenant, value.Instance, value.reservedMemory)
			if err := oneChange(result, err); err != nil {
				return Request{}, err
			}
		}
		if done.State != "completed" && value.FirstMS != nil {
			done.State = "partial"
		}
		_, err = tx.ExecContext(ctx, `UPDATE inference_requests SET state=?,error_kind=NULLIF(?,''),first_token_ms=COALESCE(first_token_ms,?),
			generated_tokens=?,prompt_tokens=?,output_bytes=?,ended_at=UTC_TIMESTAMP(6) WHERE tenant=? AND id=?`,
			done.State, done.Failure, done.FirstMS, done.Generated, done.Prompt, done.OutputBytes, tenant, id)
		if err != nil {
			return Request{}, err
		}
		return getRequest(ctx, tx, tenant, id)
	})
}

func (s *Store) ReapExpired(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT tenant,id FROM inference_requests WHERE state IN ('queued','bound')
		AND deadline<DATE_SUB(UTC_TIMESTAMP(6),INTERVAL 5 SECOND) ORDER BY deadline LIMIT 100`)
	if err != nil {
		return err
	}
	type pair struct{ tenant, request string }
	var expired []pair
	for rows.Next() {
		var value pair
		if err := rows.Scan(&value.tenant, &value.request); err != nil {
			rows.Close()
			return err
		}
		expired = append(expired, value)
	}
	if err := errors.Join(rows.Close(), rows.Err()); err != nil {
		return err
	}
	for _, value := range expired {
		if _, err := s.Finish(ctx, value.tenant, value.request, Completion{State: "failed", Failure: "deadline-expired"}); err != nil {
			return err
		}
	}
	return nil
}
