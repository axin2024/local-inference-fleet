package fleet

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

var instanceID = regexp.MustCompile(`^[a-f0-9]{32}$`)

type Instance struct {
	ID        string `json:"id"`
	Node      string `json:"node"`
	Epoch     uint64 `json:"node_epoch"`
	Pack      string `json:"pack"`
	State     string `json:"state"`
	Execution string `json:"execution"`
	Context   int    `json:"max_context"`
	Slots     int    `json:"slots"`
	Active    int    `json:"used_slots"`
	ProbeMS   *int   `json:"probe_ms"`
	Reused    int64  `json:"reused_bytes"`
	Fetched   int64  `json:"fetched_bytes"`
	Failure   string `json:"failure,omitempty"`
}

type Deployment struct {
	Node     string `json:"node"`
	Pack     string `json:"pack"`
	Epoch    uint64 `json:"node_epoch"`
	AllowCPU bool   `json:"allow_cpu"`
	RetryOf  string `json:"retry_of,omitempty"`
}

const instanceColumns = `id,node,node_epoch,pack,state,execution,max_context,slots,used_slots,probe_ms,bytes_reused,bytes_fetched,COALESCE(failure,'')`

type scanner interface{ Scan(...any) error }

func scanInstance(row scanner) (Instance, error) {
	var result Instance
	err := row.Scan(&result.ID, &result.Node, &result.Epoch, &result.Pack, &result.State, &result.Execution,
		&result.Context, &result.Slots, &result.Active, &result.ProbeMS, &result.Reused, &result.Fetched, &result.Failure)
	return result, missing(err)
}

func (s *Store) Deploy(ctx context.Context, i Identity, d Deployment) (Instance, error) {
	if !i.Can("operator") {
		return Instance{}, ErrDenied
	}
	if !warehouse.ValidID(d.Node) || !warehouse.ValidDigest(d.Pack) || d.Epoch == 0 || (d.RetryOf != "" && !instanceID.MatchString(d.RetryOf)) {
		return Instance{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Instance, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Instance{}, err
		}
		var online, cuda bool
		var ram, vram int64
		err := tx.QueryRowContext(ctx, `SELECT COALESCE(NOT retired AND last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6),INTERVAL ? SECOND),FALSE),
			cuda,ram_bytes,vram_bytes FROM nodes WHERE tenant=? AND id=? AND epoch=?`,
			int(HeartbeatTTL/time.Second), i.Tenant, d.Node, d.Epoch).Scan(&online, &cuda, &ram, &vram)
		if err != nil {
			return Instance{}, missing(err)
		}
		if !online {
			return Instance{}, fmt.Errorf("%w: node offline", ErrUnavailable)
		}
		pack, err := packRow(ctx, tx, i.Tenant, d.Pack)
		if err != nil {
			return Instance{}, err
		}
		prior, err := scanInstance(tx.QueryRowContext(ctx, `SELECT `+instanceColumns+` FROM instances
			WHERE tenant=? AND node=? AND node_epoch=? AND pack=? ORDER BY created_at DESC,id DESC LIMIT 1`, i.Tenant, d.Node, d.Epoch, d.Pack))
		if err != nil && !errors.Is(err, ErrMissing) {
			return Instance{}, err
		}
		if prior.ID != "" && prior.State != "evicted" && prior.State != "failed" {
			return prior, nil
		}
		if prior.ID != d.RetryOf {
			return Instance{}, fmt.Errorf("%w: expected previous deployment identifier", ErrConflict)
		}
		usedRAM, usedVRAM, err := usedMemory(ctx, tx, i.Tenant, d.Node, d.Epoch)
		if err != nil {
			return Instance{}, err
		}
		budget := pack.Manifest.Resources
		if usedRAM > ram-budget.RAMBytes {
			return Instance{}, fmt.Errorf("%w: RAM reservation", ErrCapacity)
		}
		execution, reservedVRAM := "cuda", budget.VRAMBytes
		if !cuda || reservedVRAM == 0 || usedVRAM > vram-reservedVRAM {
			if !d.AllowCPU || !budget.CPUAllowed {
				return Instance{}, fmt.Errorf("%w: GPU reservation and CPU policy", ErrCapacity)
			}
			execution, reservedVRAM = "cpu", 0
		}
		result := Instance{ID: randomHex(16), Node: d.Node, Epoch: d.Epoch, Pack: d.Pack, State: "pending",
			Execution: execution, Context: pack.Manifest.MaxContext, Slots: budget.Slots}
		_, err = tx.ExecContext(ctx, `INSERT INTO instances(tenant,id,node,node_epoch,pack,state,execution,base_ram,base_vram,max_context,kv_per_token,slots)
			VALUES(?,?,?,?,?,'pending',?,?,?,?,?,?)`, i.Tenant, result.ID, d.Node, d.Epoch, d.Pack, execution, budget.RAMBytes,
			reservedVRAM, result.Context, budget.KVPerToken, result.Slots)
		if err != nil {
			return Instance{}, err
		}
		return result, audit(ctx, tx, i, "deployment-queued", result.ID, result)
	})
}

func usedMemory(ctx context.Context, tx *sql.Tx, tenant, node string, epoch uint64) (int64, int64, error) {
	var ram, vram int64
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(base_ram+IF(execution='cpu',active_kv,0)),0),
		COALESCE(SUM(base_vram+IF(execution='cuda',active_kv,0)),0) FROM instances
		WHERE tenant=? AND node=? AND node_epoch=? AND state NOT IN ('failed','evicted')`, tenant, node, epoch).Scan(&ram, &vram)
	return ram, vram, err
}

func (s *Store) Drain(ctx context.Context, i Identity, id string) (Instance, error) {
	if !i.Can("operator") {
		return Instance{}, ErrDenied
	}
	if !instanceID.MatchString(id) {
		return Instance{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Instance, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Instance{}, err
		}
		result, err := scanInstance(tx.QueryRowContext(ctx, `SELECT `+instanceColumns+` FROM instances WHERE tenant=? AND id=?`, i.Tenant, id))
		if err != nil || result.State == "draining" || result.State == "evicting" || result.State == "evicted" || result.State == "failed" {
			return result, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE instances SET state='draining' WHERE tenant=? AND id=?`, i.Tenant, id)
		if err != nil {
			return Instance{}, err
		}
		result.State = "draining"
		return result, audit(ctx, tx, i, "deployment-draining", id, result)
	})
}

func (s *Store) NextNodeAction(ctx context.Context, i Identity, epoch uint64, session string) (Instance, error) {
	if i.Role != "node" || epoch == 0 || !instanceID.MatchString(session) {
		return Instance{}, ErrDenied
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Instance, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Instance{}, err
		}
		var retired, online bool
		if err := tx.QueryRowContext(ctx, `SELECT retired,COALESCE(last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6),INTERVAL ? SECOND),FALSE)
			FROM nodes WHERE tenant=? AND id=? AND epoch=? AND agent_session=?`, int(HeartbeatTTL/time.Second), i.Tenant, i.Actor, epoch, session).
			Scan(&retired, &online); err != nil {
			return Instance{}, missing(err)
		}
		if !retired && !online {
			return Instance{}, ErrUnavailable
		}
		value, err := scanInstance(tx.QueryRowContext(ctx, `SELECT `+instanceColumns+` FROM instances
			WHERE tenant=? AND node=? AND node_epoch=? AND ((state IN ('draining','evicting') AND used_slots=0) OR
			(state IN ('fetching','loading','pending') AND ?=FALSE))
			ORDER BY FIELD(state,'evicting','draining','loading','fetching','pending'),created_at,id LIMIT 1`, i.Tenant, i.Actor, epoch, retired))
		if errors.Is(err, ErrMissing) {
			return Instance{}, nil
		}
		if err != nil {
			return Instance{}, err
		}
		if value.State == "fetching" || value.State == "loading" || value.State == "evicting" {
			return value, nil
		}
		next := "fetching"
		if value.State == "draining" {
			next = "evicting"
		}
		result, err := tx.ExecContext(ctx, `UPDATE instances SET state=? WHERE tenant=? AND id=? AND state=?`, next, i.Tenant, value.ID, value.State)
		if err := oneChange(result, err); err != nil {
			return Instance{}, err
		}
		value.State = next
		return value, nil
	})
}

type PhaseReport struct {
	Epoch   uint64 `json:"node_epoch"`
	Session string `json:"session"`
	From    string `json:"from"`
	To      string `json:"to"`
	ProbeMS *int   `json:"probe_ms,omitempty"`
	Reused  int64  `json:"reused_bytes,omitempty"`
	Fetched int64  `json:"fetched_bytes,omitempty"`
	Engine  string `json:"engine_ref,omitempty"`
	Failure string `json:"failure,omitempty"`
}

func (s *Store) Report(ctx context.Context, i Identity, id string, r PhaseReport) error {
	if i.Role != "node" {
		return ErrDenied
	}
	validTransition := r.From == "fetching" && (r.To == "loading" || r.To == "failed") ||
		r.From == "loading" && (r.To == "ready" || r.To == "failed") ||
		r.From == "ready" && r.To == "draining" || r.From == "evicting" && r.To == "evicted"
	if !validTransition || !instanceID.MatchString(id) || !instanceID.MatchString(r.Session) || r.Epoch == 0 || r.Reused < 0 || r.Fetched < 0 ||
		r.Reused > 128<<30 || r.Fetched > 128<<30 || len(r.Failure) > 96 || !plainASCII(r.Failure) || len(r.Engine) > 128 ||
		!plainASCII(r.Engine) || (r.To == "failed" && r.Failure == "") ||
		(r.To == "ready" && (r.ProbeMS == nil || *r.ProbeMS < 0 || *r.ProbeMS > 60000 || r.Engine == "")) ||
		(r.To != "ready" && r.ProbeMS != nil) {
		return ErrInvalid
	}
	_, err := transaction(ctx, s, func(tx *sql.Tx) (bool, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return false, err
		}
		var retired bool
		var online bool
		if err := tx.QueryRowContext(ctx, `SELECT retired,COALESCE(last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6),INTERVAL ? SECOND),FALSE)
			FROM nodes WHERE tenant=? AND id=? AND epoch=? AND agent_session=?`, int(HeartbeatTTL/time.Second),
			i.Tenant, i.Actor, r.Epoch, r.Session).Scan(&retired, &online); err != nil {
			return false, missing(err)
		}
		if (!online || retired) && r.To != "evicted" {
			return false, ErrConflict
		}
		// Readiness cannot be acknowledged with weaker latency than the pinned manifest allows.
		if r.To == "ready" {
			var limit int
			err := tx.QueryRowContext(ctx, `SELECT JSON_EXTRACT(p.manifest,'$.probe.timeout_ms') FROM packs p
				JOIN instances x ON (x.tenant,x.pack)=(p.tenant,p.digest) WHERE x.tenant=? AND x.id=? AND x.node=? AND x.node_epoch=?`,
				i.Tenant, id, i.Actor, r.Epoch).Scan(&limit)
			if err != nil {
				return false, missing(err)
			}
			if *r.ProbeMS > limit {
				return false, ErrInvalid
			}
		}
		result, err := tx.ExecContext(ctx, `UPDATE instances SET state=?,probe_ms=COALESCE(?,probe_ms),
			bytes_reused=GREATEST(?,bytes_reused),bytes_fetched=GREATEST(?,bytes_fetched),engine_ref=COALESCE(NULLIF(CONVERT(? USING ascii),_ascii''),engine_ref),failure=NULLIF(?,'')
			WHERE tenant=? AND node=? AND node_epoch=? AND id=? AND state=? AND (? <> 'evicted' OR used_slots=0)`,
			r.To, r.ProbeMS, r.Reused, r.Fetched, r.Engine, r.Failure, i.Tenant, i.Actor, r.Epoch, id, r.From, r.To)
		if change := oneChange(result, err); change != nil {
			if !errors.Is(change, ErrConflict) {
				return false, change
			}
			var current string
			if err := tx.QueryRowContext(ctx, `SELECT state FROM instances WHERE tenant=? AND node=? AND node_epoch=? AND id=?`,
				i.Tenant, i.Actor, r.Epoch, id).Scan(&current); err != nil {
				return false, missing(err)
			}
			if current == r.To {
				return false, nil
			}
			return false, change
		}
		return true, audit(ctx, tx, i, "deployment-"+r.To, id, r)
	})
	return err
}

func (s *Store) Instances(ctx context.Context, i Identity) ([]Instance, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	rows, err := s.db.QueryContext(ctx, "SELECT "+instanceColumns+" FROM instances WHERE tenant=? ORDER BY created_at DESC,id DESC LIMIT 250", i.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]Instance, 0)
	for rows.Next() {
		i, err := scanInstance(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, i)
	}
	return values, rows.Err()
}
