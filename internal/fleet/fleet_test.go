package fleet

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

func TestMySQLDeploymentAndAdmission(t *testing.T) {
	dsn := os.Getenv("FLEET_TEST_DSN")
	if dsn == "" {
		t.Skip("FLEET_TEST_DSN needs an isolated empty MySQL 8.4 schema")
	}
	ctx, stop := context.WithTimeout(context.Background(), time.Minute)
	defer stop()
	must(t, Migrate(dsn, 1))
	s, err := Open(ctx, dsn)
	must(t, err)
	defer s.Close()
	grant, err := s.Provision(ctx, Identity{Tenant: "plant", Actor: "admin", Role: "admin"}, time.Hour)
	must(t, err)
	must(t, Migrate(dsn, 0))
	must(t, s.Ready(ctx))
	admin, err := s.Identify(ctx, grant.Token)
	must(t, err)
	app := Identity{Tenant: "plant", Actor: "backend", Role: "application"}
	node := Identity{Tenant: "plant", Actor: "worker-a", Role: "node"}
	session := strings.Repeat("a", 32)
	newSession := strings.Repeat("b", 32)
	h := Hardware{Engine: "llama-test", Device: "Synthetic CPU", RAM: 1 << 30, Disk: 5 << 30}
	registered, err := s.ConfigureNode(ctx, admin, node.Actor, "http://127.0.0.1:8383", 0)
	must(t, err)
	must(t, s.Heartbeat(ctx, node, registered.Epoch, session, h))
	wantErr(t, s.Heartbeat(ctx, node, registered.Epoch, newSession, h), ErrConflict)
	models, err := s.Nodes(ctx, admin)
	must(t, err)
	if len(models) != 1 || models[0].DevicePPM != nil || !models[0].Available {
		t.Fatalf("unexpected node inventory: %+v", models)
	}
	v1, err := s.RegisterPack(ctx, admin, fixture("v1"))
	must(t, err)
	v2, err := s.RegisterPack(ctx, admin, fixture("v2"))
	must(t, err)
	routeFor := func(digest string, rev uint64) (Route, error) {
		return s.PublishRoute(ctx, admin, "demo", Rollout{Expected: rev, Weights: []Weight{{Pack: digest, Percent: 100}}})
	}
	_, err = routeFor(v1.Digest, 0)
	wantErr(t, err, ErrUnavailable)
	d := Deployment{Node: node.Actor, Pack: v1.Digest, Epoch: 1}
	_, err = s.Deploy(ctx, admin, d)
	wantErr(t, err, ErrCapacity)
	d.AllowCPU = true
	instance, err := s.Deploy(ctx, admin, d)
	must(t, err)
	if instance.Execution != "cpu" {
		t.Fatal("explicit CPU fallback was not applied")
	}
	_, err = s.NodePack(ctx, node, 1, session, v1.Digest)
	wantErr(t, err, ErrMissing)
	claim, err := s.NextNodeAction(ctx, node, 1, session)
	must(t, err)
	replay, err := s.NextNodeAction(ctx, node, 1, session)
	must(t, err)
	if claim.ID != instance.ID || claim.State != "fetching" || replay != claim {
		t.Fatal("node action receipt is not stable")
	}
	_, err = s.NodePack(ctx, node, 1, session, v1.Digest)
	must(t, err)
	_, err = s.NodePack(ctx, node, 1, newSession, v1.Digest)
	wantErr(t, err, ErrMissing)
	phase := PhaseReport{Epoch: 1, Session: session, From: "fetching", To: "loading", Fetched: 126}
	must(t, s.Report(ctx, node, instance.ID, phase))
	must(t, s.Report(ctx, node, instance.ID, phase))
	ms := 321
	must(t, s.Report(ctx, node, instance.ID, PhaseReport{Epoch: 1, Session: session, From: "loading", To: "ready", ProbeMS: &ms, Engine: "llama-test"}))
	route, err := routeFor(v1.Digest, 0)
	must(t, err)
	if route.Revision != 1 {
		t.Fatal("first route missing")
	}
	_, err = routeFor(v2.Digest, 1)
	wantErr(t, err, ErrUnavailable)
	makeRequest := func(key, version string, context int) (Request, error) {
		return s.Enqueue(ctx, app, Submission{Deduplication: key, Digest: warehouse.Digest([]byte(key + version)), Model: "demo", Version: version,
			Context: context, MaxTokens: 20, Streaming: true, Timeout: 30 * time.Second})
	}
	t.Run("expired lease blocks work until the same process revalidates", func(t *testing.T) {
		_, err := s.db.ExecContext(ctx, `UPDATE nodes SET last_heartbeat=DATE_SUB(UTC_TIMESTAMP(6),INTERVAL 16 SECOND)
			WHERE tenant=? AND id=?`, node.Tenant, node.Actor)
		must(t, err)
		_, err = s.NextNodeAction(ctx, node, 1, session)
		wantErr(t, err, ErrUnavailable)
		_, err = routeFor(v1.Digest, 1)
		wantErr(t, err, ErrUnavailable)
		queued, err := makeRequest("expired-lease", "v1", 50)
		must(t, err)
		_, err = s.Bind(ctx, app, queued.ID)
		wantErr(t, err, ErrUnavailable)
		must(t, s.Heartbeat(ctx, node, 1, session, h))
		_, err = s.Bind(ctx, app, queued.ID)
		wantErr(t, err, ErrUnavailable)
		claim, err := s.NextNodeAction(ctx, node, 1, session)
		must(t, err)
		if claim.ID != instance.ID || claim.State != "fetching" || claim.ProbeMS != nil {
			t.Fatalf("old readiness survived an expired lease: %+v", claim)
		}
		must(t, s.Report(ctx, node, claim.ID, phase))
		must(t, s.Report(ctx, node, claim.ID, PhaseReport{Epoch: 1, Session: session, From: "loading", To: "ready", ProbeMS: &ms, Engine: "llama-test"}))
		recovered, err := s.Bind(ctx, app, queued.ID)
		must(t, err)
		if recovered.Instance != claim.ID || recovered.Attempt == nil || recovered.Attempt.Engine == nil || *recovered.Attempt.Engine != h.Engine {
			t.Fatalf("recovered assignment lost its validated engine: %+v", recovered)
		}
		_, err = s.Finish(ctx, app.Tenant, recovered.ID, Completion{State: "completed"})
		must(t, err)
	})
	_, err = makeRequest("oversize", "", 251)
	wantErr(t, err, ErrContext)
	a, err := makeRequest("same-a", "v1", 50)
	must(t, err)
	dup, err := makeRequest("same-a", "v1", 50)
	must(t, err)
	if !dup.Replayed || a.ID != dup.ID {
		t.Fatal("duplicate created a new request")
	}
	_, err = makeRequest("same-a", "", 50)
	wantErr(t, err, ErrConflict)
	b, err := makeRequest("same-b", "", 50)
	must(t, err)
	var first, second Assignment
	var firstErr, secondErr error
	var join sync.WaitGroup
	join.Add(2)
	go func() { defer join.Done(); first, firstErr = s.Bind(ctx, app, a.ID) }()
	go func() { defer join.Done(); second, secondErr = s.Bind(ctx, app, b.ID) }()
	join.Wait()
	must(t, firstErr)
	wantErr(t, secondErr, ErrCapacity)
	if first.Instance != instance.ID || first.ActualVersion != "v1" || second.ID != "" || first.Route == nil || *first.Route != 1 {
		t.Fatal("the final slot was not assigned to the first queued request")
	}
	d.Pack = v2.Digest
	other, err := s.Deploy(ctx, admin, d)
	must(t, err)
	_, err = s.NextNodeAction(ctx, node, 1, session)
	must(t, err)
	must(t, s.Report(ctx, node, other.ID, phase))
	must(t, s.Report(ctx, node, other.ID, PhaseReport{Epoch: 1, Session: session, From: "loading", To: "ready", ProbeMS: &ms, Engine: "llama-test"}))
	secondRoute, err := routeFor(v2.Digest, 1)
	must(t, err)
	third, err := makeRequest("new-c", "", 50)
	must(t, err)
	assigned, err := s.Bind(ctx, app, third.ID)
	must(t, err)
	if secondRoute.Revision != 2 || assigned.ActualVersion != "v2" || assigned.Instance == first.Instance {
		t.Fatal("rollout did not isolate active requests")
	}
	rollback, err := s.PublishRoute(ctx, admin, "demo", Rollout{Expected: 2, Rollback: 1})
	must(t, err)
	if rollback.Revision != 3 || rollback.RollbackOf == nil || *rollback.RollbackOf != 1 {
		t.Fatal("rollback source was not recorded")
	}
	_, err = s.Drain(ctx, admin, instance.ID)
	must(t, err)
	blocked, err := s.NextNodeAction(ctx, node, 1, session)
	must(t, err)
	if blocked.ID != "" {
		t.Fatal("active instance was offered for eviction")
	}
	must(t, s.MarkFirstToken(ctx, app.Tenant, a.ID, 82))
	settled, err := s.Finish(ctx, app.Tenant, a.ID, Completion{State: "failed", Failure: "upstream-eof"})
	must(t, err)
	if settled.State != "partial" || settled.FirstMS == nil || *settled.FirstMS != 82 {
		t.Fatal("interrupted stream lost timing or was marked complete")
	}
	if settled.Attempt == nil || settled.Attempt.Version != "v1" || settled.Attempt.Execution != "cpu" ||
		settled.QueueMS == nil || settled.ExecutionMS == nil || settled.GenerationMS == nil {
		t.Fatalf("completed attempt did not preserve model and timing: %+v", settled)
	}
	retired, err := s.NextNodeAction(ctx, node, 1, session)
	must(t, err)
	if retired.State != "evicting" || retired.ID != instance.ID {
		t.Fatal("drained instance did not become safe to evict")
	}
	must(t, s.Report(ctx, node, retired.ID, PhaseReport{Epoch: 1, Session: session, From: "evicting", To: "evicted"}))
	_, err = s.Bind(ctx, app, b.ID)
	wantErr(t, err, ErrUnavailable)
	_, err = s.Request(ctx, Identity{Tenant: "other", Actor: "backend", Role: "application"}, a.ID)
	wantErr(t, err, ErrMissing)
	must(t, s.RetireNode(ctx, admin, node.Actor, 1))
	wantErr(t, s.Heartbeat(ctx, node, 1, session, h), ErrConflict)
	stat, err := s.Metrics(ctx, admin)
	must(t, err)
	if len(stat.Requests) != 4 || len(stat.Hardware) == 0 || stat.Hardware[0].Usage != nil {
		t.Fatal("metric evidence is incomplete")
	}
	t.Run("batch preserves partial decisions and exact replay", func(t *testing.T) {
		batchNode := Identity{Tenant: admin.Tenant, Actor: "batch-node", Role: "node"}
		_, err := s.ConfigureNode(ctx, admin, batchNode.Actor, "http://127.0.0.1:8384", 0)
		must(t, err)
		must(t, s.Heartbeat(ctx, batchNode, 1, newSession, h))
		budget := int64(130 << 20)
		selection := BatchInput{Key: "acceptance-batch", Pack: v2.Digest, Engine: h.Engine, MaxRAM: &budget, AllowCPU: true,
			Targets: []BatchTarget{{Node: batchNode.Actor, Epoch: 1}, {Node: node.Actor, Epoch: 1}}}
		batch, err := s.DeployBatch(ctx, admin, selection)
		must(t, err)
		if len(batch.Items) != 2 || batch.Items[0].Instance == nil || batch.Items[0].EstimatedFree == nil ||
			batch.Items[0].EstimatedFree.RAM != h.RAM-v2.Manifest.Resources.RAMBytes || batch.Items[0].Instance.Engine != h.Engine ||
			batch.Items[1].Code != "unavailable" || batch.Items[1].Instance != nil {
			t.Fatalf("incorrect batch receipt: %+v", batch)
		}
		child := batch.Items[0].Instance.ID
		claim, err := s.NextNodeAction(ctx, batchNode, 1, newSession)
		must(t, err)
		if claim.ID != child || claim.Engine != h.Engine {
			t.Fatalf("batch did not schedule its pinned instance: %+v", claim)
		}
		phase := PhaseReport{Epoch: 1, Session: newSession, From: "fetching", To: "loading"}
		must(t, s.Report(ctx, batchNode, child, phase))
		phase = PhaseReport{Epoch: 1, Session: newSession, From: "loading", To: "ready", ProbeMS: &ms, Engine: "wrong-engine"}
		wantErr(t, s.Report(ctx, batchNode, child, phase), ErrInvalid)
		phase.Engine = h.Engine
		must(t, s.Report(ctx, batchNode, child, phase))
		replay, err := s.DeployBatch(ctx, admin, selection)
		must(t, err)
		if !replay.Replayed || replay.ID != batch.ID || replay.Items[0].Instance.ID != child || replay.Items[0].Instance.State != "pending" {
			t.Fatalf("batch replay failed to preserve committed receipt: %+v", replay)
		}
		selection.Engine = "different-engine"
		_, err = s.DeployBatch(ctx, admin, selection)
		wantErr(t, err, ErrConflict)
		status, err := s.Instance(ctx, admin, child)
		must(t, err)
		if status.State != "ready" {
			t.Fatalf("live child does not reflect completed work: %+v", status)
		}
		outsider := Identity{Tenant: "other", Actor: admin.Actor, Role: "admin"}
		_, err = s.DeploymentBatch(ctx, outsider, batch.ID)
		wantErr(t, err, ErrMissing)
		timeline, err := s.Timeline(ctx, admin, child, 0)
		must(t, err)
		if len(timeline.Events) != 4 || timeline.Events[0].Action != "deployment-ready" || timeline.Events[0].Actor != batchNode.Actor ||
			strings.Contains(string(timeline.Events[0].Detail), newSession) {
			t.Fatalf("unexpected child timeline or leaked session: %+v", timeline)
		}
		hidden, err := s.Timeline(ctx, outsider, child, 0)
		must(t, err)
		if len(hidden.Events) != 0 {
			t.Fatalf("other tenant could read instance timeline: %+v", hidden)
		}
	})

	t.Run("old node generation cannot return after retirement and replacement", func(t *testing.T) {
		_, err := s.Finish(ctx, app.Tenant, third.ID, Completion{State: "completed"})
		must(t, err)
		final, err := s.NextNodeAction(ctx, node, 1, session)
		must(t, err)
		if final.ID != other.ID || final.State != "evicting" {
			t.Fatalf("retired generation did not offer its last drained instance: %+v", final)
		}
		must(t, s.Report(ctx, node, final.ID, PhaseReport{Epoch: 1, Session: session, From: "evicting", To: "evicted"}))
		newNode, err := s.ConfigureNode(ctx, admin, node.Actor, "http://127.0.0.1:8383", 1)
		must(t, err)
		if newNode.Epoch != 2 {
			t.Fatalf("replacement did not advance generation: %+v", newNode)
		}
		must(t, s.Heartbeat(ctx, node, 2, newSession, h))
		wantErr(t, s.Heartbeat(ctx, node, 1, session, h), ErrMissing)
	})

	t.Run("usage window preserves unknown samples and paginates ties", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Microsecond)
		_, err := s.SetLimits(ctx, admin, Limits{Active: 8, Queued: 160})
		must(t, err)
		measured, err := makeRequest("measured", "v2", 50)
		must(t, err)
		assignment, err := s.Bind(ctx, app, measured.ID)
		must(t, err)
		if assignment.Attempt == nil || assignment.Attempt.Version != "v2" {
			t.Fatalf("unexpected measured attempt: %+v", assignment)
		}
		prompt, output := int64(8), int64(0)
		_, err = s.Finish(ctx, app.Tenant, measured.ID, Completion{State: "completed", Prompt: &prompt, Generated: &output})
		must(t, err)
		for index := range 102 {
			_, err := makeRequest("paging-"+strconv.Itoa(index), "v2", 50)
			must(t, err)
		}
		_, err = s.db.ExecContext(ctx, "UPDATE inference_requests SET enqueued_at=? WHERE tenant=? AND dedupe_key LIKE 'paging-%'", now, app.Tenant)
		must(t, err)
		filter := RequestFilter{Model: "demo", State: "queued", From: now, Until: now.Add(time.Minute)}
		page, err := s.Requests(ctx, admin, filter)
		must(t, err)
		if len(page.Requests) != 100 || page.Before == "" {
			t.Fatalf("incorrect first page: %d requests, cursor %q", len(page.Requests), page.Before)
		}
		filter.Before = page.Before
		next, err := s.Requests(ctx, admin, filter)
		must(t, err)
		if len(next.Requests) != 2 || next.Before != "" || next.Requests[0].ID >= page.Before {
			t.Fatalf("pagination repeated or lost tied records: %+v", next)
		}
		until := now.Add(time.Minute)
		_, err = s.db.ExecContext(ctx, `UPDATE inference_requests SET enqueued_at=? WHERE tenant=? AND dedupe_key='paging-0'`, until, app.Tenant)
		must(t, err)
		alternative := fixture("v2")
		alternative.Model = "demo-alternative"
		alternativePack, err := s.RegisterPack(ctx, admin, alternative)
		must(t, err)
		_, err = s.db.ExecContext(ctx, `UPDATE inference_requests SET pack=? WHERE tenant=? AND dedupe_key='paging-1'`, alternativePack.Digest, app.Tenant)
		must(t, err)
		other := Identity{Tenant: "annex", Actor: admin.Actor, Role: "admin"}
		_, err = s.Provision(ctx, other, time.Hour)
		must(t, err)
		otherPack, err := s.RegisterPack(ctx, other, fixture("v2"))
		must(t, err)
		_, err = s.db.ExecContext(ctx, `INSERT INTO inference_requests(tenant,id,actor,dedupe_key,input_digest,model,requested_version,
			context_tokens,max_tokens,streaming,state,deadline,pack,prompt_tokens,generated_tokens,enqueued_at)
			SELECT ?,id,actor,dedupe_key,input_digest,model,requested_version,context_tokens,max_tokens,streaming,state,deadline,?,99,11,enqueued_at
			FROM inference_requests WHERE tenant=? AND id=?`, other.Tenant, otherPack.Digest, app.Tenant, measured.ID)
		must(t, err)
		usageFilter := RequestFilter{Model: "demo", From: now, Until: until}
		rows, err := s.Usage(ctx, admin, usageFilter)
		must(t, err)
		if len(rows) != 3 {
			t.Fatalf("report did not group model packs separately: %+v", rows)
		}
		for _, row := range rows {
			if row.Tenant != app.Tenant || row.Model != "demo" || row.Version != "v2" {
				t.Fatalf("unexpected usage scope: %+v", row)
			}
		}
		if rows[0].State != "queued" || rows[0].PackModel != "demo" || rows[0].Requests != 100 || rows[0].OutputTokens != nil ||
			rows[1].State != "queued" || rows[1].PackModel != "demo-alternative" || rows[1].Requests != 1 || rows[1].OutputTokens != nil {
			t.Fatalf("usage did not include the start, exclude the end, or separate packs: %+v", rows)
		}
		if rows[2].State != "completed" || rows[2].MeasuredOutput != 1 || rows[2].OutputTokens == nil || *rows[2].OutputTokens != 0 {
			t.Fatalf("report did not separate a measured zero from missing data: %+v", rows)
		}
		otherRows, err := s.Usage(ctx, other, usageFilter)
		must(t, err)
		if len(otherRows) != 1 || otherRows[0].Tenant != other.Tenant || otherRows[0].Requests != 1 ||
			otherRows[0].OutputTokens == nil || *otherRows[0].OutputTokens != 11 {
			t.Fatalf("usage crossed tenant scope: %+v", otherRows)
		}
	})
}

func fixture(version string) warehouse.Manifest {
	return warehouse.Manifest{Schema: 1, Model: "demo", Version: version, License: "Apache-2.0", Quantization: "Q4_K_M", Entry: "model.gguf",
		MaxContext: 256, Resources: warehouse.Resource{CPUAllowed: true, RAMBytes: 128 << 20, KVPerToken: 4096, Slots: 1},
		Health: warehouse.Probe{Prompt: "What is 2 + 2?", Contains: "4", TimeoutMS: 3000}, Files: []warehouse.Artifact{
			{Name: "model.gguf", Bytes: 126, SHA256: warehouse.Digest([]byte(version)), Chunks: []string{warehouse.Digest([]byte(version))}},
		}}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantErr(t *testing.T, err error, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}
