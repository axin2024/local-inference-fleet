package fleet

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type ModelImport struct {
	warehouse.Progress
	Model      string    `json:"model"`
	Version    string    `json:"version"`
	License    string    `json:"license"`
	ImportedBy string    `json:"imported_by"`
	State      string    `json:"state"`
	Updated    time.Time `json:"updated_at"`
}

func (s *Store) ImportModel(ctx context.Context, i Identity, registry *warehouse.Store, directory, license string, budget int64) (Pack, warehouse.Progress, error) {
	if !i.Can() {
		return Pack{}, warehouse.Progress{}, ErrDenied
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return Pack{}, warehouse.Progress{}, err
	}
	defer conn.Close()
	var lock string
	var total int64
	var lastUpdate time.Time
	observe := func(manifest warehouse.Manifest, progress warehouse.Progress) error {
		if lock == "" {
			var acquired sql.NullInt64
			if err := conn.QueryRowContext(ctx, `SELECT GET_LOCK(?,0)`, progress.Digest).Scan(&acquired); err != nil {
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
				return err
			}
			if !acquired.Valid || acquired.Int64 != 1 {
				return ErrConflict
			}
			lock = progress.Digest
			total = progress.Remaining
			_, err := conn.ExecContext(ctx, `INSERT INTO model_imports(tenant,digest,model,version,license,imported_by,remaining_bytes,lock_connection)
				VALUES(?,?,?,?,?,?,?,CONNECTION_ID()) AS incoming ON DUPLICATE KEY UPDATE imported_by=incoming.imported_by,
				lock_connection=incoming.lock_connection,
				reused_bytes=0,fetched_bytes=0,remaining_bytes=incoming.remaining_bytes,failed=FALSE,updated_at=UTC_TIMESTAMP(6)`,
				i.Tenant, lock, manifest.Model, manifest.Version, manifest.License, i.Actor, progress.Remaining)
			return err
		}
		if progress.Remaining > 0 && time.Since(lastUpdate) < 250*time.Millisecond {
			return nil
		}
		_, err := conn.ExecContext(ctx, `UPDATE model_imports SET reused_bytes=?,fetched_bytes=?,remaining_bytes=?,updated_at=UTC_TIMESTAMP(6)
			WHERE tenant=? AND digest=?`, progress.Reused, progress.Fetched, progress.Remaining, i.Tenant, lock)
		lastUpdate = time.Now()
		return err
	}
	manifest, progress, err := registry.ImportObserved(ctx, directory, license, budget, observe)
	if lock != "" {
		defer releaseImportLock(conn, lock)
	}
	var pack Pack
	if err == nil {
		pack, err = registerPack(ctx, conn, i, manifest, &progress, true)
	}
	if lock != "" && err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		var recordErr error
		if progress.Digest == lock && progress.Reused+progress.Fetched+progress.Remaining == total {
			_, recordErr = conn.ExecContext(cleanup, `UPDATE model_imports SET failed=TRUE,reused_bytes=?,fetched_bytes=?,remaining_bytes=?
				WHERE tenant=? AND digest=?`, progress.Reused, progress.Fetched, progress.Remaining, i.Tenant, lock)
		} else {
			_, recordErr = conn.ExecContext(cleanup, `UPDATE model_imports SET failed=TRUE WHERE tenant=? AND digest=?`, i.Tenant, lock)
		}
		err = errors.Join(err, recordErr)
	}
	return pack, progress, err
}

func releaseImportLock(conn *sql.Conn, lock string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := conn.ExecContext(ctx, `DO RELEASE_LOCK(?)`, lock); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
}

func (s *Store) ModelImports(ctx context.Context, i Identity) ([]ModelImport, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	rows, err := s.db.QueryContext(ctx, `SELECT model,digest,version,license,imported_by,reused_bytes,fetched_bytes,remaining_bytes,
		CASE WHEN failed THEN 'failed' WHEN NOT (IS_USED_LOCK(digest) <=> lock_connection) THEN 'interrupted'
		WHEN remaining_bytes=0 THEN 'verifying' ELSE 'importing' END, updated_at
		FROM model_imports WHERE tenant=? ORDER BY updated_at DESC,digest LIMIT 50`, i.Tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]ModelImport, 0)
	for rows.Next() {
		var item ModelImport
		if err := rows.Scan(&item.Model, &item.Digest, &item.Version, &item.License, &item.ImportedBy,
			&item.Reused, &item.Fetched, &item.Remaining, &item.State, &item.Updated); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}
