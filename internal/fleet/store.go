// Package fleet owns the durable catalog, admission, and rollout state.
package fleet

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	"github.com/golang-migrate/migrate/v4"
	mysqlmigration "github.com/golang-migrate/migrate/v4/database/mysql"
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

//go:embed migrations/*.up.sql
var migrations embed.FS

var (
	ErrMissing           = errors.New("object not found")
	ErrDenied            = errors.New("permission denied")
	ErrConflict          = errors.New("object state changed")
	ErrInvalid           = errors.New("invalid input")
	ErrCapacity          = errors.New("capacity unavailable")
	ErrUnavailable       = errors.New("no healthy instance for this version")
	ErrContext           = errors.New("requested context exceeds model capability")
	ErrAdmissionDeadline = errors.New("admission window elapsed")
)

type Store struct{ db *sql.DB }

func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, errors.New("invalid MySQL configuration")
	}
	cfg.ParseTime, cfg.Loc, cfg.MultiStatements = true, time.UTC, false
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 5*time.Second, 15*time.Second, 15*time.Second
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	cfg.Params["time_zone"] = "'+00:00'"
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(24)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(4 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func Migrate(dsn string, steps int) error {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return errors.New("invalid MySQL migration configuration")
	}
	cfg.MultiStatements = true
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return err
	}
	defer db.Close()
	source, err := iofs.New(migrations, "migrations")
	if err != nil {
		return err
	}
	defer source.Close()
	target, err := mysqlmigration.WithInstance(db, &mysqlmigration.Config{})
	if err != nil {
		return err
	}
	engine, err := migrate.NewWithInstance("iofs", source, "mysql", target)
	if err != nil {
		return err
	}
	if steps > 0 {
		err = engine.Steps(steps)
	} else {
		err = engine.Up()
	}
	if errors.Is(err, migrate.ErrNoChange) {
		return nil
	}
	return err
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ready(ctx context.Context) error {
	var value int
	return s.db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM inference_reservations WHERE id='')
		+ (SELECT COUNT(protected_cache_packs) FROM nodes WHERE id='')
		+ (SELECT COUNT(import_receipt) FROM packs WHERE digest='')
		+ (SELECT COUNT(*) FROM model_imports WHERE digest='')
		+ (SELECT COUNT(*) FROM fleet_app_requests WHERE request_id='')`).Scan(&value)
}

type Identity struct {
	Tenant      string `json:"tenant"`
	Actor       string `json:"actor"`
	Role        string `json:"role"`
	application string
	keyID       string
}

func (i Identity) ManagedApplication() bool { return i.application != "" }

func (i Identity) policyActor() string {
	if i.ManagedApplication() {
		return i.application
	}
	return i.Actor
}

func (i Identity) Can(roles ...string) bool {
	return i.Role == "admin" || slices.Contains(roles, i.Role)
}

type Grant struct {
	Identity
	Token   string    `json:"token"`
	Expires time.Time `json:"expires"`
}

func (s *Store) Provision(ctx context.Context, i Identity, duration time.Duration) (Grant, error) {
	if !warehouse.ValidID(i.Tenant) || !warehouse.ValidID(i.Actor) || strings.HasPrefix(i.Actor, managedActorPrefix) ||
		!slices.Contains([]string{"admin", "operator", "application", "node"}, i.Role) ||
		duration < time.Minute || duration > 31*24*time.Hour {
		return Grant{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Grant, error) {
		if _, err := tx.ExecContext(ctx, `INSERT INTO tenants(id) VALUES(?) ON DUPLICATE KEY UPDATE id=id`, i.Tenant); err != nil {
			return Grant{}, err
		}
		grant := Grant{i, randomHex(32), time.Now().UTC().Add(duration)}
		key := sha256.Sum256([]byte(grant.Token))
		_, err := tx.ExecContext(ctx, `INSERT INTO credentials(digest,tenant,actor,role,expires_at) VALUES(?,?,?,?,?)`,
			key[:], i.Tenant, i.Actor, i.Role, grant.Expires)
		return grant, err
	})
}

func (s *Store) Identify(ctx context.Context, token string) (Identity, error) {
	var i Identity
	if !warehouse.ValidDigest(token) {
		return i, ErrDenied
	}
	key := sha256.Sum256([]byte(token))
	err := s.db.QueryRowContext(ctx, `SELECT tenant,actor,role FROM credentials
		WHERE digest=? AND expires_at>UTC_TIMESTAMP(6) AND revoked_at IS NULL`, key[:]).Scan(&i.Tenant, &i.Actor, &i.Role)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrDenied
	}
	return i, err
}

func (s *Store) Revoke(ctx context.Context, i Identity, actor string) (int64, error) {
	if !i.Can() {
		return 0, ErrDenied
	}
	if !warehouse.ValidID(actor) {
		return 0, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (int64, error) {
		result, err := tx.ExecContext(ctx, `UPDATE credentials SET revoked_at=UTC_TIMESTAMP(6)
			WHERE tenant=? AND actor=? AND revoked_at IS NULL`, i.Tenant, actor)
		if err != nil {
			return 0, err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		return count, audit(ctx, tx, i, "credential-revoked", actor, map[string]int64{"count": count})
	})
}

func transaction[T any](ctx context.Context, s *Store, action func(*sql.Tx) (T, error)) (T, error) {
	return transactionOn(ctx, s.db, action)
}

type transactionSource interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

func transactionOn[T any](ctx context.Context, source transactionSource, action func(*sql.Tx) (T, error)) (T, error) {
	var zero T
	tx, err := source.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	value, err := action(tx)
	if err != nil {
		return zero, err
	}
	return value, tx.Commit()
}

func missing(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrMissing
	}
	return err
}

func conflict(err error) error {
	var server *mysql.MySQLError
	if errors.As(err, &server) && server.Number == 1062 {
		return ErrConflict
	}
	return err
}

func lockTenant(ctx context.Context, tx *sql.Tx, tenant string) (active, queued int, err error) {
	err = tx.QueryRowContext(ctx, "SELECT max_active,max_queued FROM tenants WHERE id=? FOR UPDATE", tenant).Scan(&active, &queued)
	return active, queued, missing(err)
}

func audit(ctx context.Context, tx *sql.Tx, i Identity, action, object string, data any) error {
	detail, err := json.Marshal(data)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO audit(tenant,actor,action,object_id,detail) VALUES(?,?,?,?,?)",
		i.Tenant, i.Actor, action, object, string(detail))
	return err
}

func randomHex(n int) string {
	value := make([]byte, n)
	rand.Read(value)
	return hex.EncodeToString(value)
}

type Limits struct {
	Active int `json:"max_active"`
	Queued int `json:"max_queued"`
}

func (s *Store) SetLimits(ctx context.Context, i Identity, limits Limits) (Limits, error) {
	if !i.Can() {
		return Limits{}, ErrDenied
	}
	if limits.Active < 1 || limits.Active > 256 || limits.Queued < 1 || limits.Queued > 4096 {
		return Limits{}, fmt.Errorf("%w: active or queued limit", ErrInvalid)
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Limits, error) {
		if _, err := tx.ExecContext(ctx, "UPDATE tenants SET max_active=?,max_queued=? WHERE id=?", limits.Active, limits.Queued, i.Tenant); err != nil {
			return Limits{}, err
		}
		return limits, audit(ctx, tx, i, "limits-updated", i.Tenant, limits)
	})
}
