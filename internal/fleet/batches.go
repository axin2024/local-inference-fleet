package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type BatchTarget struct {
	Node    string `json:"node"`
	Epoch   uint64 `json:"node_epoch"`
	RetryOf string `json:"retry_of,omitempty"`
}

type BatchInput struct {
	Key      string        `json:"request_key"`
	Pack     string        `json:"pack"`
	Engine   string        `json:"engine,omitempty"`
	MaxRAM   *int64        `json:"max_ram_bytes,omitempty"`
	MaxVRAM  *int64        `json:"max_vram_bytes,omitempty"`
	AllowCPU bool          `json:"allow_cpu"`
	Targets  []BatchTarget `json:"targets"`
}

type FreeEstimate struct {
	RAM  int64 `json:"ram_bytes"`
	VRAM int64 `json:"vram_bytes"`
}

type BatchItem struct {
	BatchTarget
	Instance      *Instance     `json:"instance,omitempty"`
	EstimatedFree *FreeEstimate `json:"estimated_free,omitempty"`
	Code          string        `json:"error_kind,omitempty"`
	Reason        string        `json:"error_message,omitempty"`
}

type Batch struct {
	ID       string      `json:"id"`
	Actor    string      `json:"actor"`
	Created  time.Time   `json:"created_at"`
	Input    BatchInput  `json:"selection"`
	Items    []BatchItem `json:"items"`
	Replayed bool        `json:"replayed,omitempty"`
}

func (s *Store) DeployBatch(ctx context.Context, i Identity, input BatchInput) (Batch, error) {
	if !i.Can("operator") {
		return Batch{}, ErrDenied
	}
	if !dedupeKey.MatchString(input.Key) || !warehouse.ValidDigest(input.Pack) || len(input.Targets) < 1 || len(input.Targets) > 64 ||
		len(input.Engine) > 96 || !plainASCII(input.Engine) || (input.MaxRAM != nil && *input.MaxRAM < 0) || (input.MaxVRAM != nil && *input.MaxVRAM < 0) {
		return Batch{}, ErrInvalid
	}
	seen := make(map[string]bool, len(input.Targets))
	for _, target := range input.Targets {
		if seen[target.Node] || !warehouse.ValidID(target.Node) || target.Epoch == 0 ||
			(target.RetryOf != "" && !instanceID.MatchString(target.RetryOf)) {
			return Batch{}, ErrInvalid
		}
		seen[target.Node] = true
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return Batch{}, err
	}
	digest := warehouse.Digest(encoded)
	return transaction(ctx, s, func(tx *sql.Tx) (Batch, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Batch{}, err
		}
		var storedDigest string
		var receipt []byte
		err := tx.QueryRowContext(ctx, `SELECT input_digest,receipt FROM deployment_batches WHERE tenant=? AND actor=? AND request_key=?`,
			i.Tenant, i.Actor, input.Key).Scan(&storedDigest, &receipt)
		if err == nil {
			if storedDigest != digest {
				return Batch{}, fmt.Errorf("%w: deployment batch key reused with a different selection or policy", ErrConflict)
			}
			var existing Batch
			if err := json.Unmarshal(receipt, &existing); err != nil {
				return Batch{}, err
			}
			existing.Replayed = true
			return existing, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return Batch{}, err
		}
		batch := Batch{ID: randomHex(16), Actor: i.Actor, Created: time.Now().UTC(), Input: input, Items: make([]BatchItem, 0, len(input.Targets))}
		accepted := 0
		for _, target := range input.Targets {
			item := BatchItem{BatchTarget: target}
			instance, err := deployLocked(ctx, tx, i, Deployment{Node: target.Node, Pack: input.Pack, Epoch: target.Epoch, RetryOf: target.RetryOf,
				Engine: input.Engine, MaxRAM: input.MaxRAM, MaxVRAM: input.MaxVRAM, AllowCPU: input.AllowCPU})
			if err != nil {
				item.Code = batchError(err)
				if item.Code == "" {
					return Batch{}, err
				}
				item.Reason = err.Error()
			} else {
				free, err := deploymentFree(ctx, tx, i.Tenant, instance.Node, instance.Epoch)
				if err != nil {
					return Batch{}, err
				}
				item.Instance, item.EstimatedFree = &instance, &free
				accepted++
			}
			batch.Items = append(batch.Items, item)
		}
		receipt, err = json.Marshal(batch)
		if err != nil {
			return Batch{}, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO deployment_batches(tenant,id,actor,request_key,input_digest,receipt) VALUES(?,?,?,?,?,?)`,
			i.Tenant, batch.ID, i.Actor, input.Key, digest, string(receipt))
		if err != nil {
			return Batch{}, err
		}
		return batch, audit(ctx, tx, i, "deployment-batch-created", batch.ID, map[string]int{"accepted": accepted, "rejected": len(batch.Items) - accepted})
	})
}

func batchError(err error) string {
	switch {
	case errors.Is(err, ErrMissing):
		return "not-found"
	case errors.Is(err, ErrConflict):
		return "state-changed"
	case errors.Is(err, ErrCapacity):
		return "capacity"
	case errors.Is(err, ErrUnavailable):
		return "unavailable"
	default:
		return ""
	}
}

func deploymentFree(ctx context.Context, tx *sql.Tx, tenant, node string, epoch uint64) (FreeEstimate, error) {
	var free FreeEstimate
	err := tx.QueryRowContext(ctx, `SELECT ram_bytes,vram_bytes FROM nodes WHERE tenant=? AND id=? AND epoch=?`, tenant, node, epoch).
		Scan(&free.RAM, &free.VRAM)
	if err != nil {
		return FreeEstimate{}, err
	}
	usedRAM, usedVRAM, err := usedMemory(ctx, tx, tenant, node, epoch)
	return FreeEstimate{RAM: max(0, free.RAM-usedRAM), VRAM: max(0, free.VRAM-usedVRAM)}, err
}

func (s *Store) DeploymentBatch(ctx context.Context, i Identity, id string) (Batch, error) {
	if !i.Can("operator") {
		return Batch{}, ErrDenied
	}
	if !instanceID.MatchString(id) {
		return Batch{}, ErrMissing
	}
	var receipt []byte
	if err := s.db.QueryRowContext(ctx, `SELECT receipt FROM deployment_batches WHERE tenant=? AND id=?`, i.Tenant, id).Scan(&receipt); err != nil {
		return Batch{}, missing(err)
	}
	var batch Batch
	err := json.Unmarshal(receipt, &batch)
	return batch, err
}
