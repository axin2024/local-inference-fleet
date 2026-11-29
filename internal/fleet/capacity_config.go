package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type CapacityProfile struct {
	ID           string           `json:"profile_id"`
	Pack         string           `json:"pack"`
	Engine       string           `json:"engine"`
	Device       string           `json:"device"`
	Quantization string           `json:"quantization"`
	Source       string           `json:"source"`
	Slots        int              `json:"slots"`
	Samples      int              `json:"samples"`
	ColdMS       *int             `json:"cold_ms"`
	WarmMS       *int             `json:"warm_ms"`
	PrefillTPS   *float64         `json:"prefill_tokens_per_second"`
	DecodeTPS    *float64         `json:"decode_tokens_per_second"`
	Fixture      string           `json:"fixture_digest,omitempty"`
	MeasuredAt   *time.Time       `json:"measured_at"`
	Workload     *ProfileWorkload `json:"workload,omitempty"`
}

type ProfileWorkload struct {
	NodeType     string `json:"node_type"`
	PromptTokens int    `json:"prompt_tokens"`
	OutputTokens int    `json:"generated_tokens"`
}

type Tariff struct {
	Revision     uint64 `json:"revision"`
	InputMicros  uint64 `json:"input_micros_per_million"`
	OutputMicros uint64 `json:"output_micros_per_million"`
}

func (t Tariff) estimate(input, output int) uint64 {
	return (uint64(input)*t.InputMicros + uint64(output)*t.OutputMicros + 999999) / 1000000
}

type CapacityPool struct {
	Name       string   `json:"pool"`
	Revision   uint64   `json:"revision"`
	Pack       string   `json:"pack"`
	Model      string   `json:"model"`
	Engine     string   `json:"engine"`
	Profile    string   `json:"profile_id,omitempty"`
	Domain     string   `json:"transfer_domain"`
	Nodes      []string `json:"nodes"`
	AllowCPU   bool     `json:"allow_cpu"`
	Min        int      `json:"min_replicas"`
	Max        int      `json:"max_replicas"`
	WindowMS   int      `json:"window_ms"`
	CooldownMS int      `json:"cooldown_ms"`
	MaxContext int      `json:"max_context"`
	Slots      int      `json:"slots_per_replica"`
	Tariff     Tariff   `json:"tariff"`
}

type ServiceClass struct {
	Name         string   `json:"service_class"`
	Revision     uint64   `json:"service_class_rev"`
	Enabled      bool     `json:"enabled"`
	Priority     string   `json:"priority"`
	QueueMS      int      `json:"max_queue_ms"`
	TTFTMS       int      `json:"target_ttft_ms"`
	DeadlineMS   int      `json:"max_request_ms,omitempty"`
	MaxFeeMicros *uint64  `json:"max_fee_micros,omitempty"`
	InputBudget  int      `json:"input_budget"`
	OutputBudget int      `json:"output_budget"`
	Domain       string   `json:"transfer_domain"`
	Applications []string `json:"applications"`
	Pools        []string `json:"pools"`
	Fallbacks    []string `json:"fallbacks"`
}

type Evaluation struct {
	ID             string                `json:"evaluation_id"`
	Primary        string                `json:"primary_pack"`
	Alternate      string                `json:"alternate_pack"`
	Task           string                `json:"task"`
	Domain         string                `json:"transfer_domain"`
	Report         string                `json:"report_sha256"`
	Samples        int                   `json:"samples"`
	PrimaryBPS     int                   `json:"primary_score_bps"`
	AlternateBPS   int                   `json:"alternate_score_bps"`
	MinBPS         int                   `json:"minimum_score_bps"`
	Applications   []string              `json:"applications,omitempty"`
	ApprovedModels []string              `json:"approved_models,omitempty"`
	Comparison     *EvaluationComparison `json:"comparison,omitempty"`
	ApprovedBy     string                `json:"approved_by"`
	RevokedAt      *time.Time            `json:"revoked_at"`
}

func readDocument[T any](row scanner) (T, error) {
	var value T
	var raw []byte
	if err := row.Scan(&raw); err != nil {
		return value, missing(err)
	}
	return value, json.Unmarshal(raw, &value)
}

func document(value any) (string, error) {
	raw, err := json.Marshal(value)
	return string(raw), err
}

func unique(values []string, max int, valid func(string) bool) bool {
	if len(values) > max {
		return false
	}
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if _, exists := seen[value]; exists || !valid(value) {
			return false
		}
		seen[value] = struct{}{}
	}
	return true
}

func fetchPool(ctx context.Context, q rowQueryer, tenant, name string, revision uint64) (CapacityPool, error) {
	return readDocument[CapacityPool](q.QueryRowContext(ctx, `SELECT v.specification FROM capacity_pools p
		JOIN capacity_pool_versions v ON (v.tenant,v.pool)=(p.tenant,p.name) AND v.revision=IF(?=0,p.revision,?)
		WHERE p.tenant=? AND p.name=?`, revision, revision, tenant, name))
}

func fetchClass(ctx context.Context, q rowQueryer, tenant, name string, revision uint64) (ServiceClass, error) {
	return readDocument[ServiceClass](q.QueryRowContext(ctx, `SELECT v.specification FROM service_classes c
		JOIN service_class_versions v ON (v.tenant,v.service_class)=(c.tenant,c.name) AND v.revision=IF(?=0,c.revision,?)
		WHERE c.tenant=? AND c.name=?`, revision, revision, tenant, name))
}

func fetchProfile(ctx context.Context, q rowQueryer, tenant, id string) (CapacityProfile, error) {
	return readDocument[CapacityProfile](q.QueryRowContext(ctx, `SELECT report FROM capacity_profiles WHERE tenant=? AND id=?`, tenant, id))
}

func (s *Store) RecordProfile(ctx context.Context, i Identity, p CapacityProfile) (CapacityProfile, error) {
	if !i.Can("operator") {
		return CapacityProfile{}, ErrDenied
	}
	if !warehouse.ValidDigest(p.Pack) || p.Engine == "" || len(p.Engine) > 96 || !plainASCII(p.Engine) ||
		strings.TrimSpace(p.Device) == "" || len(p.Device) > 160 || p.Slots < 1 || p.Slots > 64 {
		return CapacityProfile{}, ErrInvalid
	}
	if p.Source == "estimated" {
		if p.Slots != 1 || p.Samples != 0 || p.Fixture != "" || p.MeasuredAt != nil || p.ColdMS != nil ||
			p.WarmMS != nil || p.PrefillTPS != nil || p.DecodeTPS != nil || p.Workload != nil {
			return CapacityProfile{}, fmt.Errorf("%w: estimated profile allows one slot and no measured fields", ErrInvalid)
		}
	} else if p.Source != "measured" || p.Samples < 3 || !warehouse.ValidDigest(p.Fixture) ||
		p.MeasuredAt == nil || p.MeasuredAt.IsZero() || p.MeasuredAt.After(time.Now().Add(time.Minute)) ||
		p.ColdMS == nil || *p.ColdMS < 1 || p.WarmMS == nil || *p.WarmMS < 1 ||
		p.PrefillTPS == nil || *p.PrefillTPS <= 0 || p.DecodeTPS == nil || *p.DecodeTPS <= 0 {
		return CapacityProfile{}, fmt.Errorf("%w: measured profile requires samples, durations, rates and a fixture digest", ErrInvalid)
	}
	return transaction(ctx, s, func(tx *sql.Tx) (CapacityProfile, error) {
		pack, err := packRow(ctx, tx, i.Tenant, p.Pack)
		if err != nil {
			return CapacityProfile{}, err
		}
		if p.Slots > pack.Manifest.Resources.Slots {
			return CapacityProfile{}, fmt.Errorf("%w: profile exceeds pack slot budget", ErrInvalid)
		}
		if w := p.Workload; w != nil && (!warehouse.ValidID(w.NodeType) || w.PromptTokens < 1 ||
			w.PromptTokens > pack.Manifest.MaxContext || w.OutputTokens < 1 || w.OutputTokens > pack.Manifest.MaxContext-w.PromptTokens) {
			return CapacityProfile{}, fmt.Errorf("%w: workload needs a node type and measured token counts within the pack context", ErrInvalid)
		}
		p.ID, p.Quantization = randomHex(16), pack.Manifest.Quantization
		report, err := document(p)
		if err != nil {
			return CapacityProfile{}, fmt.Errorf("%w: invalid profile metrics", ErrInvalid)
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO capacity_profiles(tenant,id,pack,engine,device,source,report) VALUES(?,?,?,?,?,?,?)`,
			i.Tenant, p.ID, p.Pack, p.Engine, p.Device, p.Source, report)
		if err != nil {
			return CapacityProfile{}, err
		}
		return p, audit(ctx, tx, i, "capacity-profile-recorded", p.ID, p)
	})
}

func (s *Store) PutPool(ctx context.Context, i Identity, p CapacityPool) (CapacityPool, error) {
	if !i.Can("admin") {
		return CapacityPool{}, ErrDenied
	}
	if !warehouse.ValidID(p.Name) || !warehouse.ValidDigest(p.Pack) || !warehouse.ValidID(p.Domain) ||
		p.Engine == "" || len(p.Engine) > 96 || !plainASCII(p.Engine) || !unique(p.Nodes, 32, warehouse.ValidID) ||
		p.Min < 0 || p.Max < 1 || p.Min > p.Max || p.Max > len(p.Nodes) || p.WindowMS < 1000 || p.WindowMS > 600000 ||
		p.CooldownMS < 2*p.WindowMS || p.CooldownMS > 3600000 || p.MaxContext < 256 || p.MaxContext > 262144 ||
		p.Tariff.Revision == 0 || p.Tariff.InputMicros > 1e12 || p.Tariff.OutputMicros > 1e12 ||
		(p.Profile != "" && !instanceID.MatchString(p.Profile)) {
		return CapacityPool{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (CapacityPool, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return CapacityPool{}, err
		}
		prior, err := fetchPool(ctx, tx, i.Tenant, p.Name, 0)
		if err != nil && !errors.Is(err, ErrMissing) {
			return CapacityPool{}, err
		}
		if p.Revision != prior.Revision {
			return CapacityPool{}, ErrConflict
		}
		if prior.Revision != 0 && (prior.Pack != p.Pack || prior.Engine != p.Engine || prior.Domain != p.Domain) {
			return CapacityPool{}, fmt.Errorf("%w: changing pack, engine or transfer domain requires a new pool", ErrInvalid)
		}
		if prior.Revision != 0 && (p.Tariff.Revision < prior.Tariff.Revision ||
			(p.Tariff.Revision == prior.Tariff.Revision && p.Tariff != prior.Tariff)) {
			return CapacityPool{}, fmt.Errorf("%w: changed rates require an increased tariff revision", ErrConflict)
		}
		pack, err := packRow(ctx, tx, i.Tenant, p.Pack)
		if err != nil {
			return CapacityPool{}, err
		}
		if p.MaxContext > pack.Manifest.MaxContext {
			return CapacityPool{}, ErrContext
		}
		p.Slots, p.Model = 1, pack.Manifest.Model
		var device string
		if p.Profile != "" {
			profile, err := fetchProfile(ctx, tx, i.Tenant, p.Profile)
			if err != nil {
				return CapacityPool{}, err
			}
			if profile.Pack != p.Pack || profile.Engine != p.Engine {
				return CapacityPool{}, fmt.Errorf("%w: profile pack or engine differs", ErrInvalid)
			}
			device, p.Slots = profile.Device, profile.Slots
		}
		for _, node := range p.Nodes {
			var actualEngine, actualDevice string
			if err := tx.QueryRowContext(ctx, `SELECT engine,device FROM nodes WHERE tenant=? AND id=? AND NOT retired`,
				i.Tenant, node).Scan(&actualEngine, &actualDevice); err != nil {
				return CapacityPool{}, missing(err)
			}
			if actualEngine != p.Engine || (device != "" && actualDevice != device) {
				return CapacityPool{}, fmt.Errorf("%w: node does not match pool engine or device profile", ErrInvalid)
			}
		}
		p.Revision++
		return p, savePool(ctx, tx, i, p)
	})
}

func savePool(ctx context.Context, tx *sql.Tx, i Identity, p CapacityPool) error {
	spec, err := document(p)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO capacity_pools(tenant,name,revision) VALUES(?,?,?) AS proposed
		ON DUPLICATE KEY UPDATE revision=proposed.revision`, i.Tenant, p.Name, p.Revision); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO capacity_pool_versions(tenant,pool,revision,pack,specification,actor) VALUES(?,?,?,?,?,?)`,
		i.Tenant, p.Name, p.Revision, p.Pack, spec, i.Actor); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT IGNORE INTO scaling_state(tenant,pool) VALUES(?,?)`, i.Tenant, p.Name); err != nil {
		return err
	}
	return audit(ctx, tx, i, "capacity-pool-revised", p.Name, p)
}

func (s *Store) PutServiceClass(ctx context.Context, i Identity, c ServiceClass) (ServiceClass, error) {
	if !i.Can("admin") {
		return ServiceClass{}, ErrDenied
	}
	if !warehouse.ValidID(c.Name) || !warehouse.ValidID(c.Domain) ||
		!slices.Contains([]string{"interactive", "batch", "low"}, c.Priority) || c.QueueMS < 100 || c.QueueMS > 120000 ||
		(c.DeadlineMS != 0 && (c.DeadlineMS < 100 || c.DeadlineMS > 180000)) ||
		(c.MaxFeeMicros != nil && *c.MaxFeeMicros > 1e12) ||
		c.TTFTMS < 100 || c.TTFTMS > 180000 || c.InputBudget < 1 || c.InputBudget > 100000000 ||
		c.OutputBudget < 1 || c.OutputBudget > 100000000 || len(c.Pools) == 0 ||
		!unique(c.Pools, 32, warehouse.ValidID) || !unique(c.Applications, 128, warehouse.ValidID) ||
		!unique(c.Fallbacks, 32, instanceID.MatchString) {
		return ServiceClass{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (ServiceClass, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return ServiceClass{}, err
		}
		prior, err := fetchClass(ctx, tx, i.Tenant, c.Name, 0)
		if err != nil && !errors.Is(err, ErrMissing) {
			return ServiceClass{}, err
		}
		if c.Revision != prior.Revision {
			return ServiceClass{}, ErrConflict
		}
		for _, name := range c.Pools {
			pool, err := fetchPool(ctx, tx, i.Tenant, name, 0)
			if err != nil {
				return ServiceClass{}, err
			}
			if pool.Domain != c.Domain {
				return ServiceClass{}, fmt.Errorf("%w: pool transfer domain differs", ErrInvalid)
			}
		}
		for _, id := range c.Fallbacks {
			e, err := fetchEvaluation(ctx, tx, i.Tenant, id)
			if err != nil {
				return ServiceClass{}, err
			}
			if e.RevokedAt != nil || e.Domain != c.Domain {
				return ServiceClass{}, fmt.Errorf("%w: unavailable fallback evaluation", ErrInvalid)
			}
		}
		c.Revision++
		spec, err := document(c)
		if err != nil {
			return ServiceClass{}, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO service_classes(tenant,name,revision) VALUES(?,?,?) AS proposed
			ON DUPLICATE KEY UPDATE revision=proposed.revision`, i.Tenant, c.Name, c.Revision); err != nil {
			return ServiceClass{}, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO service_class_versions(tenant,service_class,revision,specification,actor) VALUES(?,?,?,?,?)`,
			i.Tenant, c.Name, c.Revision, spec, i.Actor); err != nil {
			return ServiceClass{}, err
		}
		return c, audit(ctx, tx, i, "service-class-revised", c.Name, c)
	})
}

func fetchEvaluation(ctx context.Context, q rowQueryer, tenant, id string) (Evaluation, error) {
	var result Evaluation
	var raw []byte
	var revoked *time.Time
	err := q.QueryRowContext(ctx, `SELECT report,revoked_at FROM substitution_evaluations WHERE tenant=? AND id=?`, tenant, id).Scan(&raw, &revoked)
	if err != nil {
		return result, missing(err)
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return result, err
	}
	result.RevokedAt = revoked
	return result, nil
}

func (s *Store) ApproveSubstitution(ctx context.Context, i Identity, e Evaluation) (Evaluation, error) {
	if !i.Can("admin") {
		return Evaluation{}, ErrDenied
	}
	if !warehouse.ValidDigest(e.Primary) || !warehouse.ValidDigest(e.Alternate) || e.Primary == e.Alternate ||
		!warehouse.ValidID(e.Task) || !warehouse.ValidID(e.Domain) || !warehouse.ValidDigest(e.Report) ||
		e.Samples < 10 || e.MinBPS < 1 || e.PrimaryBPS < e.MinBPS || e.AlternateBPS < e.MinBPS ||
		e.PrimaryBPS > 10000 || e.AlternateBPS > 10000 || !unique(e.Applications, 128, warehouse.ValidID) {
		return Evaluation{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Evaluation, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Evaluation{}, err
		}
		if _, err := packRow(ctx, tx, i.Tenant, e.Primary); err != nil {
			return Evaluation{}, err
		}
		alternate, err := packRow(ctx, tx, i.Tenant, e.Alternate)
		if err != nil {
			return Evaluation{}, err
		}
		if e.Comparison != nil {
			e.Comparison, err = compareEvaluation(ctx, tx, i.Tenant, e)
			if err != nil {
				return Evaluation{}, err
			}
		}
		e.ApprovedModels = []string{alternate.Manifest.Model}
		e.ID, e.ApprovedBy, e.RevokedAt = randomHex(16), i.Actor, nil
		report, err := document(e)
		if err != nil {
			return Evaluation{}, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO substitution_evaluations(tenant,id,primary_pack,alternate_pack,report,approved_by)
			VALUES(?,?,?,?,?,?)`, i.Tenant, e.ID, e.Primary, e.Alternate, report, i.Actor)
		if err != nil {
			return Evaluation{}, err
		}
		return e, audit(ctx, tx, i, "substitution-approved", e.ID, e)
	})
}

func (s *Store) RevokeSubstitution(ctx context.Context, i Identity, id string) (Evaluation, error) {
	if !i.Can("admin") {
		return Evaluation{}, ErrDenied
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Evaluation, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Evaluation{}, err
		}
		value, err := fetchEvaluation(ctx, tx, i.Tenant, id)
		if err != nil || value.RevokedAt != nil {
			return value, err
		}
		now := time.Now().UTC()
		value.RevokedAt = &now
		if _, err := tx.ExecContext(ctx, `UPDATE substitution_evaluations SET revoked_at=? WHERE tenant=? AND id=?`, now, i.Tenant, id); err != nil {
			return Evaluation{}, err
		}
		return value, audit(ctx, tx, i, "substitution-revoked", id, value)
	})
}
