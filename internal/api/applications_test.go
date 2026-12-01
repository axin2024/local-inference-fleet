package api

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
	"github.com/axin2024/local-inference-fleet/internal/warehouse"
)

func TestMySQLApplicationInference(t *testing.T) {
	dsn := os.Getenv("FLEET_TEST_APPLICATION_DSN")
	if dsn == "" {
		t.Skip("FLEET_TEST_APPLICATION_DSN needs a dedicated MySQL 8.4 test schema")
	}
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(fleet.Migrate(dsn, 0))
	store, err := fleet.Open(ctx, dsn)
	check(err)
	defer store.Close()
	admin := fleet.Identity{Tenant: "managed-fixture", Actor: "admin", Role: "admin"}
	manager := fleet.Identity{Tenant: admin.Tenant, Actor: "builder", Role: "operator"}
	adminGrant, err := store.Provision(ctx, admin, time.Hour)
	check(err)
	managerGrant, err := store.Provision(ctx, manager, time.Hour)
	check(err)
	observerGrant, err := store.Provision(ctx, fleet.Identity{Tenant: admin.Tenant, Actor: "guest", Role: "operator"}, time.Hour)
	check(err)
	outsideGrant, err := store.Provision(ctx, fleet.Identity{Tenant: "managed-outside", Actor: "admin", Role: "admin"}, time.Hour)
	check(err)
	legacyGrant, err := store.Provision(ctx, fleet.Identity{Tenant: admin.Tenant, Actor: "legacy", Role: "application"}, time.Hour)
	check(err)

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	batchEngine := newClassificationFixture()
	resume := func() { once.Do(func() { close(release) }) }
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var chat Chat
		if r.URL.Path != "/dispatch" || r.Header.Get("X-Fleet-Permit") == "" || json.NewDecoder(r.Body).Decode(&chat) != nil {
			http.Error(w, "unexpected engine call", http.StatusBadRequest)
			return
		}
		if chat.Model == "classify" {
			batchEngine.serve(w, r, chat)
			return
		}
		if len(chat.Messages) != 1 {
			http.Error(w, "expected one message", 400)
			return
		}
		if !chat.Stream {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"choices":[{"message":{"content":"fixture result"}}],"usage":{"prompt_tokens":33,"completion_tokens":7}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		switch chat.Messages[0].Content {
		case "hold":
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		case "halt":
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}],\"timings\":{\"prompt_n\":13,\"cache_n\":0,\"predicted_n\":2}}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"fixture result\"}}]}\n\n"+
			"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":33,\"completion_tokens\":7}}\n\n"+
			"data: [DONE]\n\n")
	}))
	defer upstream.Close()

	hardware := fleet.Hardware{Engine: "test-engine", Device: "Fixture CPU", RAM: 2 << 30, Disk: 3 << 30}
	const session = "12121212121212121212121212121212"
	install := func(model, version, poolName, nodeName string, slots int) (fleet.Pack, fleet.CapacityPool, fleet.Instance) {
		t.Helper()
		configured, err := store.ConfigureNode(ctx, admin, nodeName, upstream.URL, 0)
		check(err)
		node := fleet.Identity{Tenant: admin.Tenant, Actor: nodeName, Role: "node"}
		check(store.Heartbeat(ctx, node, configured.Epoch, session, hardware))
		checksum := warehouse.Digest([]byte(model))
		pack, err := store.RegisterPack(ctx, admin, warehouse.Manifest{
			Schema: 1, Model: model, Version: version, License: "Apache-2.0", Quantization: "Q4", Entry: "model.gguf", MaxContext: 2048,
			Resources: warehouse.Resource{CPUAllowed: true, RAMBytes: 128 << 20, KVPerToken: 4096, Slots: slots},
			Health:    warehouse.Probe{Prompt: "Reply 4", Contains: "4", TimeoutMS: 3000},
			Files:     []warehouse.Artifact{{Name: "model.gguf", Bytes: 64, SHA256: checksum, Chunks: []string{checksum}}},
		})
		check(err)
		profileID := ""
		if slots > 1 {
			now := time.Now()
			ms, rate := 10, 12.0
			profile, err := store.RecordProfile(ctx, admin, fleet.CapacityProfile{Source: "measured", Pack: pack.Digest, Engine: hardware.Engine, Device: hardware.Device, Slots: slots, Samples: 3, Fixture: checksum, MeasuredAt: &now, ColdMS: &ms, WarmMS: &ms, PrefillTPS: &rate, DecodeTPS: &rate})
			check(err)
			profileID = profile.ID
		}
		pool, err := store.PutPool(ctx, admin, fleet.CapacityPool{Name: poolName, Pack: pack.Digest, Engine: hardware.Engine, Profile: profileID,
			Domain: "local", Nodes: []string{nodeName}, AllowCPU: true, Min: 1, Max: 1, WindowMS: 1000, CooldownMS: 2000, MaxContext: 2048,
			Tariff: fleet.Tariff{Revision: 1, InputMicros: 1000000, OutputMicros: 1000000}})
		check(err)
		check(store.ReconcilePools(ctx, time.Now()))
		instance, err := store.NextNodeAction(ctx, node, configured.Epoch, session)
		check(err)
		check(store.Report(ctx, node, instance.ID, fleet.PhaseReport{Epoch: configured.Epoch, Session: session, From: "fetching", To: "loading"}))
		probe := 10
		check(store.Report(ctx, node, instance.ID, fleet.PhaseReport{Epoch: configured.Epoch, Session: session,
			From: "loading", To: "ready", ProbeMS: &probe, Engine: hardware.Engine}))
		return pack, pool, instance
	}
	primary, primaryPool, primaryInstance := install("m1", "m1-build-7", "primary", "primary", 1)
	alt, altPool, _ := install("m2", "m2-build-3", "secondary", "secondary", 1)
	approval, err := store.ApproveSubstitution(ctx, admin, fleet.Evaluation{Primary: primary.Digest, Alternate: alt.Digest, Task: "chat", Domain: "local",
		Report: warehouse.Digest([]byte("fixed fixture")), Samples: 20, PrimaryBPS: 9800, AlternateBPS: 9600, MinBPS: 9000})
	check(err)
	class, err := store.PutServiceClass(ctx, admin, fleet.ServiceClass{Name: "interactive", Enabled: true, Priority: "interactive",
		QueueMS: 500, TTFTMS: 1000, InputBudget: 2048, OutputBudget: 128, Domain: "local",
		Pools: []string{primaryPool.Name, altPool.Name}, Fallbacks: []string{approval.ID}})
	check(err)

	api := httptest.NewServer(New(store, nil, bytes.Repeat([]byte("x"), 32)).Handler())
	defer api.Close()
	defer resume()
	send := func(method, path, bearer, body string, wanted int, out any) (http.Header, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, method, api.URL+path, strings.NewReader(body))
		check(err)
		request.Header.Set("Authorization", "Bearer "+bearer)
		if body != "" {
			request.Header.Set("Content-Type", "application/json")
		}
		result, err := api.Client().Do(request)
		check(err)
		defer result.Body.Close()
		data, err := io.ReadAll(result.Body)
		check(err)
		if result.StatusCode != wanted {
			t.Fatalf("%s %s wanted %d, got %d: %s", method, path, wanted, result.StatusCode, data)
		}
		if out != nil {
			check(json.Unmarshal(data, out))
		}
		return result.Header, string(data)
	}
	appData := fmt.Sprintf(`{"app":"support","owner":"builder","service_class":%q,"models":["m1"],"requests_per_minute":20,"monthly_tokens":100}`, class.Name)
	send("POST", "/api/applications", managerGrant.Token, appData, 403, nil)
	var app fleet.Application
	send("POST", "/api/applications", adminGrant.Token, appData, 200, &app)
	const path = "/api/applications/support"
	var first fleet.ApplicationGrant
	send("POST", path+"/keys", adminGrant.Token, `{"lifetime_hours":2}`, 200, &first)
	t.Run("classification batch submission", func(t *testing.T) {
		testClassificationSubmission(t, api, first.Token, primaryPool, dsn)
	})
	send("GET", "/api/applications", first.Token, "", 401, nil)
	send("GET", path+"/budget", outsideGrant.Token, "", 404, nil)
	send("GET", path+"/requests", observerGrant.Token, "", 404, nil)
	_, keys := send("GET", path+"/keys", managerGrant.Token, "", 200, nil)
	if strings.Contains(keys, first.Token) || !strings.Contains(keys, first.Tail) {
		t.Fatal("key inventory must have a tail and no plaintext")
	}
	if python := os.Getenv("FLEET_TEST_APPLICATION_BROWSER"); python != "" {
		script, err := filepath.Abs("../../scripts/application-workbench-test.py")
		check(err)
		cmd := exec.CommandContext(ctx, python, script)
		cmd.Env = append(os.Environ(), "FLEET_APPLICATION_TEST_ORIGIN="+api.URL, "FLEET_APPLICATION_TEST_ADMIN="+adminGrant.Token,
			"FLEET_APPLICATION_TEST_OWNER="+managerGrant.Token)
		result, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("workbench: %v\n%s", err, result)
		}
		t.Logf("%s", result)
		check(store.Heartbeat(ctx, fleet.Identity{Tenant: admin.Tenant, Actor: "primary", Role: "node"}, 1, session, hardware))
		check(store.Heartbeat(ctx, fleet.Identity{Tenant: admin.Tenant, Actor: "secondary", Role: "node"}, 1, session, hardware))
	}
	call := func(token, id, model, content string, streaming bool) *http.Response {
		t.Helper()
		payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"max_tokens":8,"stream":%t}`, model, content, streaming)
		request, err := http.NewRequestWithContext(ctx, "POST", api.URL+"/v1/chat/completions", strings.NewReader(payload))
		check(err)
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("X-Request-ID", id)
		request.Header.Set("Content-Type", "application/json")
		result, err := api.Client().Do(request)
		check(err)
		return result
	}
	drain := func(result *http.Response, expected int, contains string) string {
		t.Helper()
		defer result.Body.Close()
		b, err := io.ReadAll(result.Body)
		check(err)
		if result.StatusCode != expected || !strings.Contains(string(b), contains) {
			t.Fatalf("inference wanted %d %q, got %d: %s", expected, contains, result.StatusCode, b)
		}
		return result.Header.Get("X-Fleet-Request")
	}
	budget := func() fleet.ApplicationBudget {
		var result fleet.ApplicationBudget
		send("GET", path+"/budget", adminGrant.Token, "", 200, &result)
		return result
	}
	record := func(id, state string) fleet.ApplicationRequest {
		t.Helper()
		if id == "" {
			t.Fatal("data plane did not return a request ID")
		}
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
			var got fleet.ApplicationRequestPage
			send("GET", path+"/requests?id="+id, managerGrant.Token, "", 200, &got)
			if len(got.Requests) == 1 && got.Requests[0].State == state {
				return got.Requests[0]
			}
		}
		t.Fatalf("%s did not reach %s", id, state)
		return fleet.ApplicationRequest{}
	}
	heldResult := make(chan error, 1)
	go func() {
		payload := strings.NewReader(`{"model":"m1","messages":[{"role":"user","content":"hold"}],"max_tokens":8,"stream":true}`)
		r, err := http.NewRequestWithContext(ctx, "POST", api.URL+"/v1/chat/completions", payload)
		if err == nil {
			r.Header.Set("Authorization", "Bearer "+first.Token)
			r.Header.Set("X-Request-ID", "held")
			r.Header.Set("Content-Type", "application/json")
			result, err := api.Client().Do(r)
			if err == nil {
				defer result.Body.Close()
				b, err := io.ReadAll(result.Body)
				if err == nil && (result.StatusCode != 200 || !strings.Contains(string(b), "[DONE]") ||
					result.Header.Get("X-Fleet-Model-Version") != "m1-build-7" || result.Header.Get("X-Fleet-Request") == "") {
					err = fmt.Errorf("invalid successful stream: %d %s", result.StatusCode, b)
				}
				heldResult <- err
				return
			}
			heldResult <- err
			return
		}
		heldResult <- err
	}()
	select {
	case <-entered:
	case err := <-heldResult:
		t.Fatalf("held request did not dispatch: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("fixed engine never saw the accepted request")
	}
	if b := budget(); b.Available != 40 || b.Reserved != 60 || b.Settled != 0 {
		t.Fatalf("incorrect simultaneous hold: %+v", b)
	}
	rejected := drain(call(first.Token, "over-budget", "m1", "hold", true), 429, "application-monthly-budget")
	if got := record(rejected, "failed"); got.Charged != 0 || got.Credential != first.ID {
		t.Fatalf("rejection did not record key attribution: %+v", got)
	}
	resume()
	check(<-heldResult)
	done := record("held", "completed")
	if done.Pool != "primary" || done.ActualModel != "m1" || done.Reserved != 60 || done.Charged != 40 || !done.Settled ||
		done.Attempt == nil || done.Attempt.Version != "m1-build-7" {
		t.Fatalf("missing routing or usage receipt: %+v", done)
	}
	drain(call(first.Token, "held", "m1", "hold", true), 409, "already-recorded")
	_, err = store.Finish(ctx, admin.Tenant, done.ID, fleet.Completion{State: "completed"})
	check(err)
	if b := budget(); b.Available != 60 || b.Reserved != 0 || b.Settled != 40 {
		t.Fatalf("settlement/replay changed account: %+v", b)
	}

	var second fleet.ApplicationGrant
	send("POST", path+"/keys", adminGrant.Token, fmt.Sprintf(`{"lifetime_hours":2,"replace":%q,"grace_seconds":90}`, first.ID), 200, &second)
	drain(call(first.Token, "old-active", "m2", "test", true), 403, "application-model-not-allowed")
	partial := call(second.Token, "disconnected", "m1", "halt", true)
	buffer := make([]byte, 512)
	n, err := partial.Body.Read(buffer)
	check(err)
	if !strings.Contains(string(buffer[:n]), "first") {
		t.Fatalf("first frame was missing: %q", buffer[:n])
	}
	send("DELETE", path+"/keys/"+second.ID, adminGrant.Token, "", 200, nil)
	drain(call(second.Token, "revoked", "m1", "test", false), 401, "credential-invalid")
	check(partial.Body.Close())
	got := record(partial.Header.Get("X-Fleet-Request"), "partial")
	if got.Charged != 15 || got.Credential != second.ID || got.Failure != "client-disconnected" {
		t.Fatalf("partial settlement or frozen authorization incorrect: %+v", got)
	}
	if b := budget(); b.Reserved != 0 || b.Settled != 55 || b.Available != 45 || len(b.Keys) != 2 {
		t.Fatalf("partial settlement left an incorrect balance: %+v", b)
	}
	db, err := sql.Open("mysql", dsn)
	check(err)
	defer db.Close()
	_, err = db.ExecContext(ctx, "UPDATE fleet_app_keys SET expires_at=UTC_TIMESTAMP(6) WHERE tenant=? AND app=? AND id=?", admin.Tenant, app.Name, first.ID)
	check(err)
	drain(call(first.Token, "expired", "m1", "test", false), 401, "credential-invalid")

	app.MonthlyTokens, app.RequestsPerMinute = 500, 1
	app, err = store.SaveApplication(ctx, admin, app)
	check(err)
	var current fleet.ApplicationGrant
	send("POST", path+"/keys", adminGrant.Token, `{"lifetime_hours":2}`, 200, &current)
	drain(call(current.Token, "rate-limited", "m1", "test", false), 429, "application-rate-limit")
	app.RequestsPerMinute = 20
	app, err = store.SaveApplication(ctx, admin, app)
	check(err)
	_, err = store.Drain(ctx, admin, primaryInstance.ID)
	check(err)
	disallowed := drain(call(current.Token, "no-alternate", "m1", "test", false), 429, "application-no-approved-fallback")
	if got := record(disallowed, "failed"); got.Charged != 0 || got.Pool != "" || got.Failure != "application-no-approved-fallback" {
		t.Fatalf("unapproved model was routed: %+v", got)
	}
	app.Models = []string{"m1", "m2"}
	_, err = store.SaveApplication(ctx, admin, app)
	check(err)
	alternate := drain(call(current.Token, "alternate", "m1", "test", false), 200, "fixture result")
	got = record(alternate, "completed")
	if got.ActualModel != "m2" || got.Pool != "secondary" || got.Evaluation != approval.ID ||
		got.RouteReason != "approved-primary-queue-timeout" || got.Attempt == nil || got.Attempt.Version != "m2-build-3" {
		t.Fatalf("approved alternate is missing execution evidence: %+v", got)
	}
	send("GET", path+"/requests?id="+alternate, outsideGrant.Token, "", 404, nil)
	_, err = store.PublishRoute(ctx, admin, "m2", fleet.Rollout{Weights: []fleet.Weight{{Pack: alt.Digest, Percent: 100}}})
	check(err)
	legacy := drain(call(legacyGrant.Token, "legacy", "m2", "test", false), 200, "fixture result")
	send("GET", "/api/requests/"+legacy, adminGrant.Token, "", 200, nil)
	send("GET", "/api/requests/"+alternate, observerGrant.Token, "", 404, nil)
	t.Run("classification lifecycle", func(t *testing.T) {
		_, pool, instance := install("classify", "release-5", "classification", "classification", 4)
		testClassificationLifecycle(t, api, store, admin, adminGrant.Token, db, pool, batchEngine, func() error {
			return store.Heartbeat(ctx, fleet.Identity{Tenant: admin.Tenant, Role: "node", Actor: "classification"}, instance.Epoch, session, hardware)
		})
	})
}
