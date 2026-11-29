package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

const HeartbeatTTL = 15 * time.Second

type Node struct {
	ID        string     `json:"id"`
	Epoch     uint64     `json:"epoch"`
	Retired   bool       `json:"retired"`
	Endpoint  string     `json:"endpoint"`
	LastBeat  *time.Time `json:"last_heartbeat"`
	Available bool       `json:"available"`
	Hardware
}

type Hardware struct {
	Engine         string    `json:"engine"`
	Device         string    `json:"device"`
	CUDA           bool      `json:"cuda"`
	RAM            int64     `json:"ram_bytes"`
	VRAM           int64     `json:"vram_bytes"`
	Disk           int64     `json:"disk_free_bytes"`
	DiskBudget     *int64    `json:"disk_budget_bytes"`
	DevicePPM      *int      `json:"device_usage_ppm"`
	ProtectedPacks *[]string `json:"protected_cache_packs,omitempty"`
}

func ValidateEndpoint(origin string) (*url.URL, error) {
	endpoint, err := url.Parse(origin)
	if err != nil || len(origin) > 512 || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Opaque != "" ||
		endpoint.RawPath != "" || (endpoint.Path != "" && endpoint.Path != "/") || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return nil, fmt.Errorf("%w: configure an HTTPS origin or HTTP loopback origin", ErrInvalid)
	}
	ip := net.ParseIP(endpoint.Hostname())
	if endpoint.Scheme != "https" && !(endpoint.Scheme == "http" && ip != nil && ip.IsLoopback()) {
		return nil, fmt.Errorf("%w: configure an HTTPS origin or HTTP loopback origin", ErrInvalid)
	}
	endpoint.Path = ""
	return endpoint, nil
}

func (s *Store) ConfigureNode(ctx context.Context, i Identity, id, origin string, expected uint64) (Node, error) {
	if !i.Can() {
		return Node{}, ErrDenied
	}
	endpoint, err := ValidateEndpoint(origin)
	if err != nil || !warehouse.ValidID(id) || expected >= 1<<62 {
		return Node{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Node, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Node{}, err
		}
		var retired bool
		var epoch uint64
		err := tx.QueryRowContext(ctx, "SELECT epoch,retired FROM nodes WHERE tenant=? AND id=? FOR UPDATE", i.Tenant, id).Scan(&epoch, &retired)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return Node{}, err
		}
		if epoch != expected || (epoch != 0 && !retired) {
			return Node{}, ErrConflict
		}
		if epoch != 0 {
			var held int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM instances WHERE tenant=? AND node=? AND node_epoch=?
				AND state NOT IN ('evicted','failed')`, i.Tenant, id, epoch).Scan(&held); err != nil {
				return Node{}, err
			}
			if held > 0 {
				return Node{}, fmt.Errorf("%w: retire all old instances first", ErrConflict)
			}
		}
		result := Node{ID: id, Epoch: epoch + 1, Endpoint: endpoint.String()}
		_, err = tx.ExecContext(ctx, `INSERT INTO nodes(tenant,id,epoch,endpoint,engine,device) VALUES(?,?,?,?,'','')
			ON DUPLICATE KEY UPDATE epoch=?,endpoint=?,retired=FALSE,engine='',device='',cuda=FALSE,ram_bytes=0,
			vram_bytes=0,disk_free=0,disk_budget_bytes=NULL,device_usage_ppm=NULL,protected_cache_packs=NULL,agent_session=NULL,last_heartbeat=NULL`,
			i.Tenant, id, result.Epoch, result.Endpoint,
			result.Epoch, result.Endpoint)
		if err != nil {
			return Node{}, err
		}
		return result, audit(ctx, tx, i, "node-configured", id, result)
	})
}

func (s *Store) RetireNode(ctx context.Context, i Identity, id string, epoch uint64) error {
	if !i.Can("operator") {
		return ErrDenied
	}
	_, err := transaction(ctx, s, func(tx *sql.Tx) (bool, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return false, err
		}
		result, err := tx.ExecContext(ctx, `UPDATE nodes SET retired=TRUE,last_heartbeat=NULL WHERE tenant=? AND id=? AND epoch=? AND retired=FALSE`,
			i.Tenant, id, epoch)
		if err := oneChange(result, err); err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE instances SET state='draining'
			WHERE tenant=? AND node=? AND node_epoch=? AND state IN ('pending','fetching','loading','ready')`, i.Tenant, id, epoch); err != nil {
			return false, err
		}
		return true, audit(ctx, tx, i, "node-retired", id, map[string]uint64{"epoch": epoch})
	})
	return err
}

func (s *Store) Heartbeat(ctx context.Context, i Identity, epoch uint64, session string, h Hardware) error {
	if i.Role != "node" {
		return ErrDenied
	}
	const maxHardwareBytes = 1 << 55
	if epoch == 0 || !instanceID.MatchString(session) || len(h.Engine) == 0 || len(h.Engine) > 96 || !plainASCII(h.Engine) || len(h.Device) < 1 ||
		len(h.Device) > 160 || !utf8.ValidString(h.Device) || h.RAM < 1 || h.RAM > maxHardwareBytes || h.VRAM < 0 ||
		h.VRAM > maxHardwareBytes || (!h.CUDA && h.VRAM != 0) || h.Disk < 0 || h.Disk > maxHardwareBytes ||
		(h.DiskBudget != nil && (*h.DiskBudget < 0 || *h.DiskBudget > h.Disk)) ||
		(h.DevicePPM != nil && (*h.DevicePPM < 0 || *h.DevicePPM > 1_000_000)) {
		return ErrInvalid
	}
	var protected *string
	if h.ProtectedPacks != nil {
		if !unique(*h.ProtectedPacks, 2048, warehouse.ValidDigest) {
			return ErrInvalid
		}
		raw, err := document(*h.ProtectedPacks)
		if err != nil {
			return err
		}
		protected = &raw
	}
	_, err := transaction(ctx, s, func(tx *sql.Tx) (bool, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return false, err
		}
		var current string
		var online, retired bool
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(agent_session,''),retired,
			COALESCE(last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6), INTERVAL ? SECOND),FALSE) FROM nodes WHERE tenant=? AND id=? AND epoch=?`,
			int(HeartbeatTTL/time.Second), i.Tenant, i.Actor, epoch).Scan(&current, &retired, &online); err != nil {
			return false, missing(err)
		}
		if retired || (online && current != session) {
			return false, ErrConflict
		}
		if current != "" && !online {
			if _, err := tx.ExecContext(ctx, `UPDATE instances SET state=IF(used_slots=0,'pending','draining'),probe_ms=NULL,engine_ref=NULL
				WHERE tenant=? AND node=? AND node_epoch=? AND state IN ('fetching','loading','ready')`, i.Tenant, i.Actor, epoch); err != nil {
				return false, err
			}
			if current != session {
				if _, err := tx.ExecContext(ctx, `UPDATE instances SET state='draining' WHERE tenant=? AND node=? AND node_epoch=? AND state='evicting'`,
					i.Tenant, i.Actor, epoch); err != nil {
					return false, err
				}
			}
			if err := audit(ctx, tx, i, "node-reconnected", i.Actor, map[string]uint64{"epoch": epoch}); err != nil {
				return false, err
			}
		}
		result, err := tx.ExecContext(ctx, `UPDATE nodes SET engine=?,device=?,cuda=?,ram_bytes=?,vram_bytes=?,disk_free=?,disk_budget_bytes=?,device_usage_ppm=?,protected_cache_packs=?,
			last_heartbeat=UTC_TIMESTAMP(6),agent_session=? WHERE tenant=? AND id=? AND epoch=? AND retired=FALSE`,
			h.Engine, h.Device, h.CUDA, h.RAM, h.VRAM, h.Disk, h.DiskBudget, h.DevicePPM, protected, session, i.Tenant, i.Actor, epoch)
		if err := oneChange(result, err); err != nil {
			return false, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO device_samples(tenant,node,window_start,epoch,disk_free,disk_budget_bytes,usage_ppm)
			VALUES(?,?,DATE_FORMAT(UTC_TIMESTAMP(),'%Y-%m-%d %H:%i:00'),?,?,?,?)
			ON DUPLICATE KEY UPDATE epoch=?,disk_free=?,disk_budget_bytes=?,usage_ppm=?`, i.Tenant, i.Actor, epoch, h.Disk, h.DiskBudget, h.DevicePPM,
			epoch, h.Disk, h.DiskBudget, h.DevicePPM)
		return true, err
	})
	return err
}

func (s *Store) Nodes(ctx context.Context, i Identity) ([]Node, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,epoch,retired,endpoint,engine,device,cuda,ram_bytes,vram_bytes,disk_free,disk_budget_bytes,
		device_usage_ppm,protected_cache_packs,last_heartbeat,COALESCE(NOT retired AND last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6),INTERVAL ? SECOND),FALSE)
		FROM nodes WHERE tenant=? ORDER BY id LIMIT 256`, int(HeartbeatTTL/time.Second), i.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]Node, 0)
	for rows.Next() {
		var n Node
		var protected []byte
		if err := rows.Scan(&n.ID, &n.Epoch, &n.Retired, &n.Endpoint, &n.Engine, &n.Device, &n.CUDA, &n.RAM, &n.VRAM,
			&n.Disk, &n.DiskBudget, &n.DevicePPM, &protected, &n.LastBeat, &n.Available); err != nil {
			return nil, err
		}
		if protected != nil && n.Available {
			if err := json.Unmarshal(protected, &n.ProtectedPacks); err != nil {
				return nil, err
			}
		}
		values = append(values, n)
	}
	return values, rows.Err()
}

type Pack struct {
	Digest     string             `json:"digest"`
	Manifest   warehouse.Manifest `json:"manifest"`
	AcceptedBy string             `json:"accepted_by"`
	Created    time.Time          `json:"created_at"`
	Import     *ImportReceipt     `json:"import_receipt,omitempty"`
}

type ImportReceipt struct {
	warehouse.Progress
	ImportedBy string    `json:"imported_by"`
	VerifiedAt time.Time `json:"verified_at"`
}

func (s *Store) RegisterPack(ctx context.Context, i Identity, manifest warehouse.Manifest) (Pack, error) {
	return registerPack(ctx, s.db, i, manifest, nil, false)
}

func (s *Store) RegisterImportedPack(ctx context.Context, i Identity, manifest warehouse.Manifest, progress warehouse.Progress) (Pack, error) {
	return registerPack(ctx, s.db, i, manifest, &progress, false)
}

func registerPack(ctx context.Context, source transactionSource, i Identity, manifest warehouse.Manifest, progress *warehouse.Progress, clearImport bool) (Pack, error) {
	if !i.Can() {
		return Pack{}, ErrDenied
	}
	digest, content, err := manifest.Digest()
	if err != nil {
		return Pack{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var receipt *string
	if progress != nil {
		var total int64
		for _, file := range manifest.Files {
			total += file.Bytes
		}
		if progress.Digest != digest || progress.Remaining != 0 || progress.Reused < 0 || progress.Reused > total ||
			progress.Fetched != total-progress.Reused {
			return Pack{}, ErrInvalid
		}
		raw, err := document(ImportReceipt{Progress: *progress, ImportedBy: i.Actor, VerifiedAt: time.Now().UTC()})
		if err != nil {
			return Pack{}, err
		}
		receipt = &raw
	}
	return transactionOn(ctx, source, func(tx *sql.Tx) (Pack, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Pack{}, err
		}
		if clearImport {
			if _, err := tx.ExecContext(ctx, `DELETE FROM model_imports WHERE tenant=? AND digest=?`, i.Tenant, digest); err != nil {
				return Pack{}, err
			}
		}
		prior, err := packRow(ctx, tx, i.Tenant, digest)
		if err == nil {
			if prior.Import == nil && receipt != nil {
				_, err := tx.ExecContext(ctx, `UPDATE packs SET import_receipt=? WHERE tenant=? AND digest=?`, receipt, i.Tenant, digest)
				if err != nil {
					return Pack{}, err
				}
				return packRow(ctx, tx, i.Tenant, digest)
			}
			return prior, nil
		}
		if !errors.Is(err, ErrMissing) {
			return Pack{}, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO packs(tenant,digest,model,version,license,manifest,accepted_by,import_receipt) VALUES(?,?,?,?,?,?,?,?)`,
			i.Tenant, digest, manifest.Model, manifest.Version, manifest.License, string(content), i.Actor, receipt)
		if err != nil {
			return Pack{}, conflict(err)
		}
		if err := audit(ctx, tx, i, "pack-registered", digest, map[string]string{"model": manifest.Model, "version": manifest.Version, "license": manifest.License}); err != nil {
			return Pack{}, err
		}
		return packRow(ctx, tx, i.Tenant, digest)
	})
}

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func packRow(ctx context.Context, q rowQueryer, tenant, digest string) (Pack, error) {
	return scanPack(q.QueryRowContext(ctx, `SELECT digest,manifest,accepted_by,created_at,import_receipt FROM packs WHERE tenant=? AND digest=?`, tenant, digest))
}

func scanPack(row scanner) (Pack, error) {
	var result Pack
	var raw string
	var receipt []byte
	err := row.Scan(&result.Digest, &raw, &result.AcceptedBy, &result.Created, &receipt)
	if err != nil {
		return result, missing(err)
	}
	result.Manifest, err = warehouse.ReadManifest(strings.NewReader(raw))
	if err == nil && receipt != nil {
		err = json.Unmarshal(receipt, &result.Import)
	}
	return result, err
}

func (s *Store) NodePack(ctx context.Context, i Identity, epoch uint64, session, digest string) (Pack, error) {
	if i.Role != "node" || !warehouse.ValidDigest(digest) || !instanceID.MatchString(session) {
		return Pack{}, ErrDenied
	}
	var count int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM instances p JOIN nodes n
		ON (n.tenant,n.id,n.epoch)=(p.tenant,p.node,p.node_epoch)
		WHERE p.tenant=? AND p.node=? AND p.node_epoch=? AND p.pack=? AND n.retired=FALSE AND n.agent_session=?
		AND n.last_heartbeat>DATE_SUB(UTC_TIMESTAMP(6),INTERVAL ? SECOND) AND p.state IN ('fetching','loading','ready')`,
		i.Tenant, i.Actor, epoch, digest, session, int(HeartbeatTTL/time.Second)).Scan(&count); err != nil {
		return Pack{}, err
	}
	if count == 0 {
		return Pack{}, ErrMissing
	}
	return packRow(ctx, s.db, i.Tenant, digest)
}

func (s *Store) Packs(ctx context.Context, i Identity) ([]Pack, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	rows, err := s.db.QueryContext(ctx, `SELECT digest,manifest,accepted_by,created_at,import_receipt FROM packs
		WHERE tenant=? ORDER BY created_at DESC,digest LIMIT 100`, i.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]Pack, 0)
	for rows.Next() {
		p, err := scanPack(rows)
		if err != nil {
			return nil, err
		}
		values = append(values, p)
	}
	return values, rows.Err()
}

func oneChange(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrConflict
	}
	return err
}

func plainASCII(value string) bool {
	for i := range len(value) {
		if value[i] < 0x20 || value[i] > 0x7e {
			return false
		}
	}
	return true
}
