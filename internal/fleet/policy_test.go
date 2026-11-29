package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

func TestCapacityPoliciesMySQL(t *testing.T) {
	dsn := os.Getenv("FLEET_TEST_DSN")
	if dsn == "" {
		t.Skip("FLEET_TEST_DSN needs an isolated MySQL 8.4 schema")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	must(t, Migrate(dsn, 0))
	s, err := Open(ctx, dsn)
	must(t, err)
	defer s.Close()
	admin := Identity{Tenant: "capacity-test", Actor: "admin", Role: "admin"}
	app := Identity{Tenant: admin.Tenant, Actor: "app", Role: "application"}
	canary := Identity{Tenant: admin.Tenant, Actor: "canary", Role: "application"}
	_, err = s.Provision(ctx, admin, time.Hour)
	must(t, err)
	_, err = s.SetLimits(ctx, admin, Limits{Active: 32, Queued: 256})
	must(t, err)
	first, spare := Identity{Tenant: admin.Tenant, Actor: "node-a", Role: "node"}, Identity{Tenant: admin.Tenant, Actor: "node-b", Role: "node"}
	hardware := Hardware{Engine: "test-engine", Device: "Test CPU", RAM: 2 << 30, Disk: 3 << 30}
	const session = "11111111111111111111111111111111"
	for n, node := range []Identity{first, spare} {
		_, err := s.ConfigureNode(ctx, admin, node.Actor, fmt.Sprintf("http://127.0.0.1:%d", 28001+n), 0)
		must(t, err)
		must(t, s.Heartbeat(ctx, node, 1, session, hardware))
	}
	a := fixture("policy-main")
	a.MaxContext = 2048
	b := fixture("policy-alt")
	b.Model, b.MaxContext, b.Quantization = "secondary", 2048, "Q8_0"
	x, err := s.RegisterPack(ctx, admin, a)
	must(t, err)
	y, err := s.RegisterPack(ctx, admin, b)
	must(t, err)
	pool := CapacityPool{Name: "first", Pack: x.Digest, Engine: hardware.Engine, Domain: "local", Nodes: []string{first.Actor, spare.Actor},
		AllowCPU: true, Min: 1, Max: 2, WindowMS: 1000, CooldownMS: 2000, MaxContext: 2048, Tariff: Tariff{Revision: 1, InputMicros: 1000000, OutputMicros: 2000000}}
	pool, err = s.PutPool(ctx, admin, pool)
	must(t, err)
	if pool.Slots != 1 {
		t.Fatal("unmeasured pool did not conservatively limit slots")
	}
	alternate := pool
	alternate.Name, alternate.Pack, alternate.Revision, alternate.Min, alternate.Max = "fallback", y.Digest, 0, 1, 1
	alternate.Nodes = []string{first.Actor}
	alternate.Tariff.OutputMicros = 3000000
	alternate, err = s.PutPool(ctx, admin, alternate)
	must(t, err)
	for _, pack := range []Pack{x, y} {
		now, cold, warm, prefill, decode := time.Now().UTC(), 200, 100, 190.0, 26.0
		profile, err := s.RecordProfile(ctx, admin, CapacityProfile{Pack: pack.Digest, Engine: hardware.Engine, Device: hardware.Device,
			Source: "measured", Slots: 1, Samples: 4, Fixture: warehouse.Digest([]byte("input")),
			ColdMS: &cold, WarmMS: &warm, PrefillTPS: &prefill, DecodeTPS: &decode, MeasuredAt: &now})
		must(t, err)
		if profile.Quantization != pack.Manifest.Quantization {
			t.Fatalf("wrong quantization recorded: %+v", profile)
		}
	}
	e, err := s.ApproveSubstitution(ctx, admin, Evaluation{Primary: x.Digest, Alternate: y.Digest, Task: "chat", Domain: "local",
		Report: warehouse.Digest([]byte("quality corpus")), Samples: 25, PrimaryBPS: 9500, AlternateBPS: 9200, MinBPS: 9000})
	must(t, err)
	class, err := s.PutServiceClass(ctx, admin, ServiceClass{Name: "chat", Enabled: true, Priority: "interactive", QueueMS: 12000,
		TTFTMS: 1000, InputBudget: 2048, OutputBudget: 128, Domain: "local", Applications: []string{app.Actor},
		Pools: []string{pool.Name, alternate.Name}, Fallbacks: []string{e.ID}})
	must(t, err)
	now := time.Now().UTC().Truncate(time.Millisecond)
	must(t, s.ReconcilePools(ctx, now))
	ready := func(node Identity, expectedPack string, fail bool) Instance {
		t.Helper()
		value, err := s.NextNodeAction(ctx, node, 1, session)
		must(t, err)
		if value.Pack != expectedPack || value.State != "fetching" {
			t.Fatalf("unexpected warmup on %q: %+v", node.Actor, value)
		}
		must(t, s.Report(ctx, node, value.ID, PhaseReport{Epoch: 1, Session: session, From: "fetching", To: "loading"}))
		if fail {
			must(t, s.Report(ctx, node, value.ID, PhaseReport{Epoch: 1, Session: session, From: "loading", To: "failed", Failure: "engine-start-failed"}))
		} else {
			probe := 51
			must(t, s.Report(ctx, node, value.ID, PhaseReport{Epoch: 1, Session: session, From: "loading", To: "ready", ProbeMS: &probe, Engine: hardware.Engine}))
		}
		return value
	}
	ready(first, y.Digest, false)
	original := ready(first, x.Digest, false)
	input := ReservationInput{Class: class.Name, Model: "demo", Task: "chat", InputTokens: 100, MaxOutput: 48, Deadline: now.Add(70 * time.Second)}
	tooLong := input
	tooLong.InputTokens = 2048
	_, err = s.Reserve(ctx, app, "context", tooLong)
	wantErr(t, err, ErrContext)
	forbidden := input
	forbidden.Fallbacks = []string{"unapproved"}
	_, err = s.Reserve(ctx, app, "approved", forbidden)
	wantErr(t, err, ErrInvalid)
	_, err = s.Reserve(ctx, canary, "scoped-class", input)
	wantErr(t, err, ErrMissing)
	start := func(actor Identity, key string, data ReservationInput) (Reservation, Request) {
		t.Helper()
		r, err := s.Reserve(ctx, actor, key, data)
		must(t, err)
		if r.State != "reserved" {
			t.Fatalf("request %s not reserved: %+v", key, r)
		}
		entry, err := s.AttachReservation(ctx, actor, r.ID, Submission{Model: data.Model, Context: 90, MaxTokens: 40,
			Digest: warehouse.Digest([]byte(key)), Streaming: true})
		must(t, err)
		return r, entry
	}
	initial, job := start(app, "initial", input)
	duplicate, err := s.Reserve(ctx, app, "initial", input)
	must(t, err)
	if duplicate.ID != initial.ID || !duplicate.Replayed {
		t.Fatal("reservation replay created another object")
	}
	_, err = s.Reservation(ctx, canary, initial.ID)
	wantErr(t, err, ErrMissing)
	assigned, err := s.Bind(ctx, app, job.ID)
	must(t, err)
	if assigned.Instance != original.ID || assigned.Capacity == nil || assigned.Capacity.Model != input.Model {
		t.Fatal("initial request was incorrectly routed")
	}
	queued, work := start(app, "wait-for-scale", input)
	must(t, s.ReconcilePools(ctx, now.Add(time.Second)))
	firstOverload, err := s.CapacityOverview(ctx, admin)
	must(t, err)
	if len(firstOverload.Actions) != 2 {
		t.Fatalf("one congested window changed scale: %+v", firstOverload.Actions)
	}
	must(t, s.ReconcilePools(ctx, now.Add(2*time.Second)))
	must(t, s.ReconcilePools(ctx, now.Add(2*time.Second)))
	_, err = s.Bind(ctx, app, work.ID)
	wantErr(t, err, ErrCapacity)
	failed := ready(spare, x.Digest, true)
	must(t, s.ReconcilePools(ctx, now.Add(3*time.Second)))
	view, err := s.CapacityOverview(ctx, admin)
	must(t, err)
	if len(view.Actions) != 4 || len(view.Profiles) != 2 || view.Actions[0].Action != "backoff" || view.Actions[0].Instance != failed.ID {
		t.Fatalf("incorrect scale or failure history: %+v", view.Actions)
	}
	value, err := s.CancelReservation(ctx, app, queued.ID)
	must(t, err)
	if value.State != "cancelled" || value.Usage != nil || value.Released == nil {
		t.Fatalf("cancelled queue created generation charges: %+v", value)
	}
	prompt, token, firstMS := int64(21), int64(20), int64(67)
	must(t, s.RecordStreamUsage(ctx, app.Tenant, job.ID, Completion{FirstMS: &firstMS, Generated: &token, Prompt: &prompt, UsageSource: "engine-stream"}))
	done, err := s.Finish(ctx, app.Tenant, job.ID, Completion{State: "cancelled", Failure: "client-disconnected"})
	must(t, err)
	value, err = s.Reservation(ctx, app, initial.ID)
	must(t, err)
	if done.State != "partial" || value.Usage == nil || value.Usage.Generated == nil || *value.Usage.Generated != 20 ||
		value.Usage.Charge == nil || *value.Usage.Charge != 61 || value.Usage.Source != "engine-stream" {
		t.Fatalf("partial settlement lost actual counters or rates: %+v %+v", done, value.Usage)
	}
	retry := input
	retry.RetryOf = initial.ID
	retried, retriedJob := start(app, "retry-partial", retry)
	reused, err := s.Reserve(ctx, app, "retry-partial", retry)
	must(t, err)
	if retried.RetryOf != initial.ID || reused.ID != retried.ID || !reused.Replayed {
		t.Fatalf("retry lost its parent, or replay created a new reservation: %+v %+v", retried, reused)
	}
	different := retry
	different.RetryOf = queued.ID
	_, err = s.Reserve(ctx, app, "retry-partial", different)
	wantErr(t, err, ErrConflict)
	_, err = s.Bind(ctx, app, retriedJob.ID)
	must(t, err)
	_, err = s.Finish(ctx, app.Tenant, retriedJob.ID, Completion{State: "completed", Generated: &token, Prompt: &prompt})
	must(t, err)
	retry.RetryOf = retried.ID
	_, err = s.Reserve(ctx, app, "retry-success", retry)
	wantErr(t, err, ErrConflict)
	ledgerFilter := UsageLedgerFilter{RequestFilter: RequestFilter{From: now.Add(-time.Minute), Until: now.Add(time.Minute)}, Pool: pool.Name}
	ledger, err := s.UsageLedger(ctx, admin, ledgerFilter)
	must(t, err)
	_, err = s.UsageLedger(ctx, app, ledgerFilter)
	wantErr(t, err, ErrDenied)
	entries := make(map[string]UsageLedgerEntry)
	for _, entry := range ledger.Entries {
		entries[entry.ReservationID] = entry
	}
	cancelled, partial, settled := entries[queued.ID], entries[initial.ID], entries[retried.ID]
	if len(entries) != 3 || cancelled.RequestID != work.ID || cancelled.RequestState != "cancelled" ||
		cancelled.UsageID != "" || cancelled.SettledTokens != nil ||
		partial.UsageID != initial.ID || partial.ActualPool != pool.Name || partial.ActualRevision == nil || *partial.ActualRevision != pool.Revision ||
		partial.RequestState != "partial" || partial.Usage == nil || partial.Usage.Source != "engine-stream" ||
		settled.RetryOf != initial.ID || settled.RequestID != retriedJob.ID || settled.UsageID != retried.ID ||
		settled.SettledTokens == nil || *settled.SettledTokens != prompt+token || settled.Usage == nil || settled.Usage.Charge == nil || *settled.Usage.Charge != 61 {
		t.Fatalf("usage ledger mixed cancelled, partial or retry records: %+v", ledger)
	}
	ledgerFilter.Object = retriedJob.ID
	ledger, err = s.UsageLedger(ctx, admin, ledgerFilter)
	must(t, err)
	if len(ledger.Entries) != 1 || ledger.Entries[0].UsageID != retried.ID {
		t.Fatalf("exact request filter was not applied: %+v", ledger)
	}
	t.Logf("Usage ledger: queued cancellation without charge; partial %s → retry %s, %d tokens, %d micros",
		partial.UsageID, settled.UsageID, *settled.SettledTokens, *settled.Usage.Charge)
	feeLimit := uint64(200)
	budget := class
	budget.Name, budget.Revision, budget.DeadlineMS, budget.MaxFeeMicros = "budget", 0, 25000, &feeLimit
	budget, err = s.PutServiceClass(ctx, admin, budget)
	must(t, err)
	limited := input
	limited.Class, limited.Fallbacks = budget.Name, []string{"secondary"}
	_, err = s.Reserve(ctx, canary, "fee-scope", limited)
	wantErr(t, err, ErrMissing)
	over := limited
	over.InputTokens = 110
	rejected, err := s.Reserve(ctx, app, "fee-rejected", over)
	must(t, err)
	if rejected.Reason != "request-fee-budget" || rejected.State != "rejected" || rejected.Released == nil ||
		rejected.PrimaryQuote == nil || *rejected.PrimaryQuote != 206 {
		t.Fatalf("unaffordable request was not rejected with its quote: %+v", rejected)
	}
	reserved, pricedJob := start(app, "fee-compatible", limited)
	if reserved.PrimaryQuote == nil || *reserved.PrimaryQuote != 196 || len(reserved.alternatives) != 0 ||
		reserved.Expires.Sub(reserved.Created) > 25*time.Second || !reserved.Expires.Before(limited.Deadline) {
		t.Fatalf("fee or deadline constraints were not applied: %+v", reserved)
	}
	_, err = s.Bind(ctx, app, pricedJob.ID)
	must(t, err)
	newLimit := uint64(0)
	budget.MaxFeeMicros = &newLimit
	_, err = s.PutServiceClass(ctx, admin, budget)
	must(t, err)
	actualPrompt := int64(190)
	_, err = s.Finish(ctx, app.Tenant, pricedJob.ID, Completion{State: "completed", Generated: &token, Prompt: &actualPrompt})
	must(t, err)
	priced, err := s.Reservation(ctx, app, reserved.ID)
	must(t, err)
	replay, err := s.Reserve(ctx, app, "fee-compatible", limited)
	must(t, err)
	if priced.MaxFeeMicros == nil || *priced.MaxFeeMicros != feeLimit || *priced.Usage.Charge != feeLimit ||
		*priced.Usage.Prompt != actualPrompt || replay.MaxFeeMicros == nil || *replay.MaxFeeMicros != feeLimit || !replay.Replayed {
		t.Fatalf("settlement or replay is not tied to the original fee revision: %+v %+v", priced, replay)
	}
	t.Logf("request limit: class_rev=%d quote=%d actual_prompt=%d charge=%d rejected_quote=%d", priced.ClassRevision,
		*priced.PrimaryQuote, *priced.Usage.Prompt, *priced.Usage.Charge, *rejected.PrimaryQuote)
	input.Fallbacks = []string{"secondary"}
	switching, request := start(app, "switch", input)
	_, err = s.db.ExecContext(ctx, `UPDATE inference_reservations SET switch_after=DATE_SUB(UTC_TIMESTAMP(6),INTERVAL 1 SECOND) WHERE tenant=? AND id=?`, app.Tenant, switching.ID)
	must(t, err)
	assigned, err = s.Bind(ctx, app, request.ID)
	must(t, err)
	if assigned.Pack != y.Digest || assigned.Capacity.Evaluation != e.ID || assigned.Capacity.Model != "secondary" {
		t.Fatalf("invalid pre-dispatch fallback: %+v", assigned)
	}
	_, err = s.RevokeSubstitution(ctx, admin, e.ID)
	must(t, err)
	_, err = s.Bind(ctx, app, request.ID)
	wantErr(t, err, ErrConflict)
	_, err = s.Finish(ctx, app.Tenant, request.ID, Completion{State: "completed", Generated: &token, Prompt: &prompt})
	must(t, err)
	_, err = s.Reserve(ctx, app, "revoked", input)
	wantErr(t, err, ErrInvalid)
	view, err = s.CapacityOverview(ctx, admin)
	must(t, err)
	if view.Outstanding != 0 || view.Evaluations[0].RevokedAt == nil {
		t.Fatalf("did not release reservations or commit revocation: %+v", view)
	}
	metrics, err := s.Metrics(ctx, admin)
	must(t, err)
	if len(metrics.Hardware) == 0 || metrics.Hardware[0].Usage != nil {
		t.Fatal("unknown device sampling became a measured zero")
	}
	t.Logf("A1-A4 A6-A12: class=%d, scale_actions=%d, partial_tokens=%d, outstanding=%d", class.Revision, len(view.Actions), token, view.Outstanding)
}

func TestFairDispatchMySQL(t *testing.T) {
	dsn := os.Getenv("FLEET_TEST_DSN")
	if dsn == "" {
		t.Skip("FLEET_TEST_DSN needs an isolated MySQL 8.4 schema")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	must(t, Migrate(dsn, 0))
	s, err := Open(ctx, dsn)
	must(t, err)
	defer s.Close()
	members := []FairMember{{Tenant: "fair-east", Weight: 60}, {Tenant: "fair-west", Weight: 40}}
	now := time.Now().UTC().Truncate(time.Millisecond)
	queued := map[string]Reservation{}
	for _, m := range members {
		a := Identity{Tenant: m.Tenant, Actor: "admin", Role: "admin"}
		_, err := s.Provision(ctx, a, time.Hour)
		must(t, err)
		_, err = s.ConfigureNode(ctx, a, "pending", "http://127.0.0.1:21890", 0)
		must(t, err)
		must(t, s.Heartbeat(ctx, Identity{Tenant: a.Tenant, Actor: "pending", Role: "node"}, 1, strings.Repeat("c", 32),
			Hardware{Engine: "test-engine", Device: "Test CPU", RAM: 1 << 30, Disk: 1 << 30}))
		pack, err := s.RegisterPack(ctx, a, fixture("fair"))
		must(t, err)
		_, err = s.PutPool(ctx, a, CapacityPool{Name: "normal", Pack: pack.Digest, Engine: "test-engine", Domain: "local", Nodes: []string{"pending"},
			Min: 0, Max: 1, WindowMS: 1000, CooldownMS: 2000, MaxContext: 256, AllowCPU: true, Tariff: Tariff{Revision: 1}})
		must(t, err)
		_, err = s.PutServiceClass(ctx, a, ServiceClass{Name: "interactive", Priority: "interactive", Enabled: true, QueueMS: 30000,
			TTFTMS: 1000, InputBudget: 1000, OutputBudget: 1000, Domain: "local", Pools: []string{"normal"}})
		must(t, err)
		app := Identity{Tenant: a.Tenant, Actor: "workload", Role: "application"}
		r, err := s.Reserve(ctx, app, "sustained-backlog", ReservationInput{Class: "interactive", Model: "demo", InputTokens: 100,
			MaxOutput: 20, Deadline: now.Add(time.Minute)})
		must(t, err)
		request, err := s.AttachReservation(ctx, app, r.ID, Submission{Model: "demo", Context: 80, MaxTokens: 18,
			Digest: warehouse.Digest([]byte("sustained")), Streaming: true})
		must(t, err)
		r.State, r.RequestID = "queued", request.ID
		queued[m.Tenant] = r
	}
	must(t, s.ConfigureFairGroup(ctx, FairGroup{ID: "acceptance", Limit: 10, Members: members}))
	grant := func(tenant string, at time.Time) error {
		_, err := transaction(ctx, s, func(tx *sql.Tx) (struct{}, error) {
			if _, _, err := lockTenant(ctx, tx, tenant); err != nil {
				return struct{}{}, err
			}
			return struct{}{}, takeFairGrant(ctx, tx, tenant, at)
		})
		return err
	}
	for window := 0; window < 20; window++ {
		at := now.Add(time.Duration(window) * time.Second)
		for _, m := range members {
			for n := 0; n < 11; n++ {
				err := grant(m.Tenant, at)
				if n == m.Weight/10 {
					wantErr(t, err, ErrCapacity)
					break
				}
				must(t, err)
			}
		}
	}
	report := map[string][]FairWindow{}
	for _, m := range members {
		windows, err := s.FairWindows(ctx, Identity{Tenant: m.Tenant, Actor: "ops", Role: "operator"})
		must(t, err)
		if len(windows) != 20 {
			t.Fatalf("expected 20 stable windows, got %d", len(windows))
		}
		for n, window := range windows {
			if window.Sequence != uint64(20-n) || window.Admitted*10 != m.Weight {
				t.Fatalf("fairness displaced configured share: %+v", window)
			}
		}
		report[m.Tenant] = windows
		observation := now.Add(19*time.Second + 250*time.Millisecond)
		state, err := transaction(ctx, s, func(tx *sql.Tx) (*ReservationQueue, error) {
			return reservationQueue(ctx, tx, m.Tenant, queued[m.Tenant], observation)
		})
		must(t, err)
		if state.Fair == nil || state.Fair.Weight != m.Weight || state.Fair.Weights != 100 || state.Fair.Admitted != m.Weight/10 ||
			state.Fair.Share != m.Weight/10 || state.WaitedMS <= 0 || state.Reason != "fair-window" || state.NextCheck == nil ||
			state.NextCheck.Sub(observation) != 750*time.Millisecond {
			t.Fatalf("wrong reservation fairness estimate for %s: %+v, share %+v", m.Tenant, state, state.Fair)
		}
		t.Logf("%s: waited %d ms, weight %d/100, %d of %d protected grants used, fairness recheck in 750 ms", m.Tenant,
			state.WaitedMS, state.Fair.Weight, state.Fair.Admitted, state.Fair.Limit)
	}
	if filepath := os.Getenv("FLEET_FAIR_EVIDENCE"); filepath != "" {
		data, err := json.MarshalIndent(report, "", "  ")
		must(t, err)
		must(t, os.WriteFile(filepath, append(data, '\n'), 0644))
	}
}

func TestFairBudgetBorrowsOnlyIdleShare(t *testing.T) {
	two := []shareCandidate{{name: "a", weight: 60, grants: 6, backlog: true}, {name: "b", weight: 40, backlog: true}}
	if canGrant("a", 10, 1, two) || !canGrant("b", 10, 1, two) {
		t.Fatal("backlogged peer has no protected allowance")
	}
	two[1].backlog = false
	if !canGrant("a", 10, 1, two) {
		t.Fatal("idle share is not available to a backlogged tenant")
	}
}
