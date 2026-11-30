package fleet

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

const managedActorPrefix = "managed-app-"
const appSecretPrefix = "lif_"

type Application struct {
	Name              string   `json:"app"`
	Owner             string   `json:"owner"`
	Class             string   `json:"service_class"`
	Models            []string `json:"models"`
	RequestsPerMinute int      `json:"requests_per_minute"`
	MonthlyTokens     int64    `json:"monthly_tokens"`
	Revision          uint64   `json:"revision"`
}

const applicationSelect = "SELECT app,owner,service_class,allowed_models,requests_per_minute,monthly_tokens,revision FROM fleet_applications"

func scanApplication(row scanner) (Application, error) {
	var app Application
	var models []byte
	if err := row.Scan(&app.Name, &app.Owner, &app.Class, &models, &app.RequestsPerMinute, &app.MonthlyTokens, &app.Revision); err != nil {
		return app, missing(err)
	}
	return app, json.Unmarshal(models, &app.Models)
}

func getApplication(ctx context.Context, q rowQueryer, tenant, name string) (Application, error) {
	return scanApplication(q.QueryRowContext(ctx, applicationSelect+" WHERE tenant=? AND app=?", tenant, name))
}

func (s *Store) Application(ctx context.Context, i Identity, name string) (Application, error) {
	if !i.Can("operator") {
		return Application{}, ErrDenied
	}
	value, err := getApplication(ctx, s.db, i.Tenant, name)
	if err == nil && !i.Can() && value.Owner != i.Actor {
		return Application{}, ErrMissing
	}
	return value, err
}

func (s *Store) Applications(ctx context.Context, i Identity) ([]Application, error) {
	if !i.Can("operator") {
		return nil, ErrDenied
	}
	rows, err := s.db.QueryContext(ctx, applicationSelect+" WHERE tenant=? AND (? OR owner=?) ORDER BY app", i.Tenant, i.Can(), i.Actor)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]Application, 0)
	for rows.Next() {
		value, err := scanApplication(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}

func (s *Store) SaveApplication(ctx context.Context, i Identity, app Application) (Application, error) {
	if !i.Can() {
		return Application{}, ErrDenied
	}
	if !warehouse.ValidID(app.Name) || !warehouse.ValidID(app.Owner) || !warehouse.ValidID(app.Class) ||
		len(app.Models) == 0 || !unique(app.Models, 16, warehouse.ValidID) ||
		app.RequestsPerMinute < 1 || app.RequestsPerMinute > 10000 || app.MonthlyTokens < 1 || app.MonthlyTokens > 1_000_000_000_000 {
		return Application{}, ErrInvalid
	}
	encoded, err := document(app.Models)
	if err != nil {
		return Application{}, err
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Application, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Application{}, err
		}
		if _, err := fetchClass(ctx, tx, i.Tenant, app.Class, 0); err != nil {
			return Application{}, err
		}
		if app.Revision == 0 {
			_, err = tx.ExecContext(ctx, "INSERT INTO fleet_applications(tenant,app,actor,owner,service_class,allowed_models,requests_per_minute,monthly_tokens) VALUES(?,?,?,?,?,?,?,?)",
				i.Tenant, app.Name, managedActorPrefix+randomHex(16), app.Owner, app.Class, encoded, app.RequestsPerMinute, app.MonthlyTokens)
			err = conflict(err)
		} else {
			result, failure := tx.ExecContext(ctx, "UPDATE fleet_applications SET owner=?,service_class=?,allowed_models=?,requests_per_minute=?,monthly_tokens=?,revision=revision+1 WHERE tenant=? AND app=? AND revision=?",
				app.Owner, app.Class, encoded, app.RequestsPerMinute, app.MonthlyTokens, i.Tenant, app.Name, app.Revision)
			err = oneChange(result, failure)
		}
		if err != nil {
			return Application{}, err
		}
		app.Revision++
		return app, audit(ctx, tx, i, "application-saved", app.Name, app)
	})
}

type ApplicationKey struct {
	ID      string     `json:"id"`
	Tail    string     `json:"tail"`
	Expires time.Time  `json:"expires_at"`
	Revoked *time.Time `json:"revoked_at,omitempty"`
	LastUse *time.Time `json:"last_used_at,omitempty"`
	Created time.Time  `json:"created_at"`
}

type ApplicationGrant struct {
	ApplicationKey
	Token string `json:"token"`
}

type ApplicationKeyInput struct {
	LifetimeHours int    `json:"lifetime_hours"`
	Replace       string `json:"replace,omitempty"`
	GraceSeconds  int    `json:"grace_seconds,omitempty"`
}

func (s *Store) ApplicationKeys(ctx context.Context, i Identity, name string) ([]ApplicationKey, error) {
	if _, err := s.Application(ctx, i, name); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT id,tail,expires_at,revoked_at,last_used_at,created_at FROM fleet_app_keys WHERE tenant=? AND app=? ORDER BY created_at DESC,id", i.Tenant, name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]ApplicationKey, 0)
	for rows.Next() {
		var key ApplicationKey
		if err := rows.Scan(&key.ID, &key.Tail, &key.Expires, &key.Revoked, &key.LastUse, &key.Created); err != nil {
			return nil, err
		}
		result = append(result, key)
	}
	return result, rows.Err()
}

func (s *Store) IssueApplicationKey(ctx context.Context, i Identity, name string, input ApplicationKeyInput) (ApplicationGrant, error) {
	if !i.Can() {
		return ApplicationGrant{}, ErrDenied
	}
	if input.LifetimeHours < 1 || input.LifetimeHours > 24*366 || input.GraceSeconds < 0 || input.GraceSeconds > 7*24*3600 ||
		(input.Replace == "" && input.GraceSeconds != 0) || (input.Replace != "" && !instanceID.MatchString(input.Replace)) {
		return ApplicationGrant{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (ApplicationGrant, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return ApplicationGrant{}, err
		}
		if _, err := getApplication(ctx, tx, i.Tenant, name); err != nil {
			return ApplicationGrant{}, err
		}
		var now time.Time
		if err := tx.QueryRowContext(ctx, "SELECT UTC_TIMESTAMP(6)").Scan(&now); err != nil {
			return ApplicationGrant{}, err
		}
		if input.Replace != "" {
			var oldExpiry time.Time
			err := tx.QueryRowContext(ctx, "SELECT expires_at FROM fleet_app_keys WHERE tenant=? AND app=? AND id=? AND revoked_at IS NULL AND expires_at>?",
				i.Tenant, name, input.Replace, now).Scan(&oldExpiry)
			if err != nil {
				return ApplicationGrant{}, missing(err)
			}
			if cutoff := now.Add(time.Duration(input.GraceSeconds) * time.Second); cutoff.Before(oldExpiry) {
				if _, err := tx.ExecContext(ctx, "UPDATE fleet_app_keys SET expires_at=? WHERE tenant=? AND app=? AND id=?", cutoff, i.Tenant, name, input.Replace); err != nil {
					return ApplicationGrant{}, err
				}
			}
		}
		token := appSecretPrefix + randomHex(32)
		key := ApplicationKey{ID: randomHex(16), Tail: token[len(token)-8:], Created: now, Expires: now.Add(time.Duration(input.LifetimeHours) * time.Hour)}
		digest := sha256.Sum256([]byte(token))
		_, err := tx.ExecContext(ctx, "INSERT INTO fleet_app_keys(tenant,app,id,digest,tail,expires_at,created_at) VALUES(?,?,?,?,?,?,?)",
			i.Tenant, name, key.ID, digest[:], key.Tail, key.Expires, key.Created)
		if err != nil {
			return ApplicationGrant{}, err
		}
		return ApplicationGrant{key, token}, audit(ctx, tx, i, "application-key-issued", name,
			map[string]any{"key_id": key.ID, "replaces": input.Replace, "grace_seconds": input.GraceSeconds})
	})
}

func (s *Store) RevokeApplicationKey(ctx context.Context, i Identity, name, id string) error {
	if !i.Can() {
		return ErrDenied
	}
	_, err := transaction(ctx, s, func(tx *sql.Tx) (bool, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return false, err
		}
		result, err := tx.ExecContext(ctx, "UPDATE fleet_app_keys SET revoked_at=UTC_TIMESTAMP(6) WHERE tenant=? AND app=? AND id=? AND revoked_at IS NULL",
			i.Tenant, name, id)
		if err != nil {
			return false, err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return false, err
		}
		if count == 0 {
			var revoked time.Time
			err = tx.QueryRowContext(ctx, "SELECT revoked_at FROM fleet_app_keys WHERE tenant=? AND app=? AND id=?", i.Tenant, name, id).Scan(&revoked)
			return false, missing(err)
		}
		return true, audit(ctx, tx, i, "application-key-revoked", name, map[string]string{"key_id": id})
	})
	return err
}

func (s *Store) IdentifyInference(ctx context.Context, token string) (Identity, error) {
	suffix, appKey := strings.CutPrefix(token, appSecretPrefix)
	if !appKey {
		return s.Identify(ctx, token)
	}
	if !warehouse.ValidDigest(suffix) {
		return Identity{}, ErrDenied
	}
	digest := sha256.Sum256([]byte(token))
	i := Identity{Role: "application"}
	err := s.db.QueryRowContext(ctx, "SELECT k.tenant,k.app,k.id,a.actor FROM fleet_app_keys k JOIN fleet_applications a ON (a.tenant,a.app)=(k.tenant,k.app) WHERE k.digest=? AND k.revoked_at IS NULL AND k.expires_at>UTC_TIMESTAMP(6)",
		digest[:]).Scan(&i.Tenant, &i.application, &i.keyID, &i.Actor)
	if errors.Is(err, sql.ErrNoRows) {
		return Identity{}, ErrDenied
	}
	return i, err
}

const applicationActorFilter = "NOT EXISTS (SELECT 1 FROM fleet_applications managed WHERE managed.tenant=r.tenant AND managed.actor=r.actor AND managed.owner<>?)"

func applicationActorAccess(ctx context.Context, q rowQueryer, i Identity, actor string) error {
	if i.Role == "application" && actor != i.Actor {
		return ErrMissing
	}
	if i.Role != "operator" || !strings.HasPrefix(actor, managedActorPrefix) {
		return nil
	}
	var denied bool
	err := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM fleet_applications WHERE tenant=? AND actor=? AND owner<>?)",
		i.Tenant, actor, i.Actor).Scan(&denied)
	if err == nil && denied {
		return ErrMissing
	}
	return err
}
