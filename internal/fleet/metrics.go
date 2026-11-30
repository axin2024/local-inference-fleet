package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

type DeviceSample struct {
	Node       string    `json:"node"`
	Time       time.Time `json:"time"`
	Epoch      uint64    `json:"epoch"`
	Disk       int64     `json:"disk_free_bytes"`
	DiskBudget *int64    `json:"disk_budget_bytes"`
	Usage      *int      `json:"device_usage_ppm"`
}

type Metrics struct {
	Requests   []Request      `json:"requests"`
	Hardware   []DeviceSample `json:"hardware"`
	Benchmarks []Benchmark    `json:"benchmarks"`
}

type Benchmark struct {
	ID      string          `json:"id"`
	Pack    string          `json:"pack"`
	Node    string          `json:"node"`
	Fixture string          `json:"fixture_digest"`
	Result  json.RawMessage `json:"result"`
	Created time.Time       `json:"created_at"`
}

func (s *Store) RecordBenchmark(ctx context.Context, i Identity, b Benchmark) (Benchmark, error) {
	if !i.Can("operator") {
		return Benchmark{}, ErrDenied
	}
	if !warehouse.ValidDigest(b.Pack) || !warehouse.ValidDigest(b.Fixture) || !warehouse.ValidID(b.Node) ||
		len(b.Result) > 128<<10 || !json.Valid(b.Result) || len(b.Result) == 0 || b.Result[0] != '{' {
		return Benchmark{}, ErrInvalid
	}
	return transaction(ctx, s, func(tx *sql.Tx) (Benchmark, error) {
		if _, _, err := lockTenant(ctx, tx, i.Tenant); err != nil {
			return Benchmark{}, err
		}
		var held int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM instances WHERE tenant=? AND pack=? AND node=?`, i.Tenant, b.Pack, b.Node).Scan(&held); err != nil {
			return Benchmark{}, err
		}
		if held == 0 {
			return Benchmark{}, ErrMissing
		}
		b.ID, b.Created = randomHex(16), time.Now().UTC()
		_, err := tx.ExecContext(ctx, `INSERT INTO benchmark_runs(tenant,id,pack,node,fixture_digest,result,created_at) VALUES(?,?,?,?,?,?,?)`,
			i.Tenant, b.ID, b.Pack, b.Node, b.Fixture, string(b.Result), b.Created)
		if err != nil {
			return Benchmark{}, err
		}
		return b, audit(ctx, tx, i, "benchmark-recorded", b.ID, map[string]string{"pack": b.Pack, "fixture": b.Fixture})
	})
}

func (s *Store) Metrics(ctx context.Context, i Identity) (Metrics, error) {
	result := Metrics{Requests: []Request{}, Hardware: []DeviceSample{}, Benchmarks: []Benchmark{}}
	if !i.Can("operator") {
		return result, ErrDenied
	}
	where, args := " WHERE r.tenant=?", []any{i.Tenant}
	if i.Role == "operator" {
		where += " AND " + applicationActorFilter
		args = append(args, i.Actor)
	}
	requests, err := s.db.QueryContext(ctx, requestSelect+where+" ORDER BY r.enqueued_at DESC,r.id LIMIT 250", args...)
	if err != nil {
		return result, err
	}
	defer requests.Close()
	for requests.Next() {
		value, err := scanRequest(requests)
		if err != nil {
			return result, err
		}
		result.Requests = append(result.Requests, value)
	}
	if err := requests.Err(); err != nil {
		return result, err
	}
	hardware, err := s.db.QueryContext(ctx, `SELECT node,window_start,epoch,disk_free,disk_budget_bytes,usage_ppm FROM device_samples
		WHERE tenant=? ORDER BY window_start DESC,node LIMIT 240`, i.Tenant)
	if err != nil {
		return result, err
	}
	defer hardware.Close()
	for hardware.Next() {
		var sample DeviceSample
		if err := hardware.Scan(&sample.Node, &sample.Time, &sample.Epoch, &sample.Disk, &sample.DiskBudget, &sample.Usage); err != nil {
			return result, err
		}
		result.Hardware = append(result.Hardware, sample)
	}
	if err := hardware.Err(); err != nil {
		return result, err
	}
	bench, err := s.db.QueryContext(ctx, `SELECT id,pack,node,fixture_digest,result,created_at FROM benchmark_runs
		WHERE tenant=? ORDER BY created_at DESC,id LIMIT 40`, i.Tenant)
	if err != nil {
		return result, err
	}
	defer bench.Close()
	for bench.Next() {
		var value Benchmark
		if err := bench.Scan(&value.ID, &value.Pack, &value.Node, &value.Fixture, &value.Result, &value.Created); err != nil {
			return result, err
		}
		result.Benchmarks = append(result.Benchmarks, value)
	}
	return result, bench.Err()
}
