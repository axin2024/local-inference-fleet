package api

import (
	"context"
	"database/sql"
	"errors"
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

func TestMySQLNodeWorkbench(t *testing.T) {
	dsn := os.Getenv("FLEET_TEST_DSN")
	if dsn == "" || os.Getenv("FLEET_TEST_NODE_BROWSER") != "1" {
		t.Skip("use the isolated Nodes browser scenario")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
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
	admin := fleet.Identity{Tenant: "workbench", Actor: "node-operator", Role: "admin"}
	credential, err := store.Provision(ctx, admin, time.Hour)
	check(err)
	conn, err := sql.Open("mysql", dsn)
	check(err)
	defer conn.Close()
	register := func(id string) fleet.Node {
		node, err := store.ConfigureNode(ctx, admin, id, "http://127.0.0.1:8383", 0)
		check(err)
		return node
	}
	report := func(id string, node fleet.Node, hardware fleet.Hardware) {
		identity := fleet.Identity{Tenant: admin.Tenant, Actor: id, Role: "node"}
		check(store.Heartbeat(ctx, identity, node.Epoch, strings.Repeat("a", 32), hardware))
	}
	register("unreported")
	budget := int64(1 << 30)
	gpu := fleet.Hardware{Engine: "fixture-cuda", Device: "Fixture CUDA", CUDA: true, RAM: 8 << 30, VRAM: 2 << 30,
		Disk: 5 << 30, DiskBudget: &budget}
	report("stale-gpu", register("stale-gpu"), gpu)
	_, err = conn.ExecContext(ctx, `UPDATE nodes SET last_heartbeat=DATE_SUB(UTC_TIMESTAMP(6),INTERVAL 30 SECOND)
		WHERE tenant=? AND id='stale-gpu'`, admin.Tenant)
	check(err)
	retired := register("retired-gpu")
	report("retired-gpu", retired, gpu)
	check(store.RetireNode(ctx, admin, retired.ID, retired.Epoch))
	content := []byte("verified test model package")
	copy(content, "GGUF\x03\x00\x00\x00")
	checksum := warehouse.Digest(content)
	manifest := warehouse.Manifest{Schema: 1, Model: "fixture", Version: "registered", License: "Apache-2.0", Quantization: "Q4",
		Entry: "model.gguf", MaxContext: 2048, Resources: warehouse.Resource{CPUAllowed: true, RAMBytes: 128 << 20, KVPerToken: 4096, Slots: 1},
		Health: warehouse.Probe{Prompt: "Reply 4", Contains: "4", TimeoutMS: 3000}, Files: []warehouse.Artifact{
			{Name: "model.gguf", Bytes: int64(len(content)), SHA256: checksum, Chunks: []string{checksum}},
		}}
	source := t.TempDir()
	_, encoded, err := manifest.Digest()
	check(err)
	check(os.WriteFile(filepath.Join(source, "manifest.json"), encoded, 0600))
	check(os.WriteFile(filepath.Join(source, manifest.Entry), content, 0600))
	registry, err := warehouse.OpenStore(t.TempDir())
	check(err)
	defer registry.Close()
	manifest, progress, err := registry.Import(ctx, source, manifest.License, 1<<20)
	check(err)
	incomplete := progress
	incomplete.Remaining = 1
	if _, err := store.RegisterImportedPack(ctx, admin, manifest, incomplete); !errors.Is(err, fleet.ErrInvalid) {
		t.Fatalf("unfinished import accepted: %v", err)
	}
	pack, err := store.RegisterImportedPack(ctx, admin, manifest, progress)
	check(err)
	manifest.Version = "legacy"
	_, err = store.RegisterPack(ctx, admin, manifest)
	check(err)
	pending := manifest
	pending.Version = "incoming"
	incomingDir := t.TempDir()
	incomingDigest, incomingJSON, err := pending.Digest()
	check(err)
	check(os.WriteFile(filepath.Join(incomingDir, "manifest.json"), incomingJSON, 0600))
	check(os.WriteFile(filepath.Join(incomingDir, pending.Entry), content, 0600))
	if _, _, err := store.ImportModel(ctx, admin, registry, incomingDir, pending.License, 1); err == nil {
		t.Fatal("under-budget import completed")
	}
	imports, err := store.ModelImports(ctx, admin)
	check(err)
	if len(imports) != 1 || imports[0].State != "failed" || imports[0].Remaining != int64(len(content)) {
		t.Fatalf("failed import state: %+v", imports)
	}
	blocker := manifest
	blocker.Version = "fixture-holding-storage"
	blocked, unblock := make(chan struct{}), make(chan struct{})
	var release sync.Once
	advance := func() { release.Do(func() { close(unblock) }) }
	defer advance()
	blockResult := make(chan error, 1)
	go func() {
		_, err := registry.Stage(ctx, blocker, 1<<20, func(_ context.Context, _ warehouse.Artifact, _ int64, buffer []byte) error {
			close(blocked)
			select {
			case <-unblock:
				copy(buffer, content)
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		blockResult <- err
	}()
	select {
	case <-blocked:
	case err := <-blockResult:
		t.Fatalf("warehouse fixture failed: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	importResult := make(chan error, 1)
	go func() {
		_, _, err := store.ImportModel(ctx, admin, registry, incomingDir, pending.License, 1<<20)
		importResult <- err
	}()
	for {
		imports, err = store.ModelImports(ctx, admin)
		check(err)
		if len(imports) == 1 && imports[0].State == "importing" {
			break
		}
		select {
		case err := <-importResult:
			t.Fatalf("import finished before browser readback: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if imports[0].Digest != incomingDigest || imports[0].Fetched != 0 || imports[0].Remaining != int64(len(content)) {
		t.Fatalf("active import metadata: %+v", imports[0])
	}
	duplicate, cancelDuplicate := context.WithTimeout(ctx, 2*time.Second)
	_, _, err = store.ImportModel(duplicate, admin, registry, incomingDir, pending.License, 1<<20)
	cancelDuplicate()
	if !errors.Is(err, fleet.ErrConflict) {
		t.Fatalf("concurrent import: %v", err)
	}
	foreign, err := store.ModelImports(ctx, fleet.Identity{Tenant: "foreign", Actor: "other", Role: "operator"})
	check(err)
	if len(foreign) != 0 {
		t.Fatalf("foreign imports: %+v", foreign)
	}
	if _, err := store.ModelImports(ctx, fleet.Identity{Tenant: admin.Tenant, Actor: "app", Role: "application"}); !errors.Is(err, fleet.ErrDenied) {
		t.Fatalf("application accessed imports: %v", err)
	}
	live := register("live-cpu")
	protected := []string{pack.Digest}
	liveHardware := fleet.Hardware{Engine: "fixture-llama", Device: "Fixture CPU", RAM: 1 << 30, Disk: 2 << 30,
		ProtectedPacks: &protected}
	report(live.ID, live, liveHardware)
	instance, err := store.Deploy(ctx, admin, fleet.Deployment{Node: live.ID, Epoch: live.Epoch, Pack: pack.Digest, AllowCPU: true})
	check(err)
	identity := fleet.Identity{Tenant: admin.Tenant, Actor: live.ID, Role: "node"}
	session := strings.Repeat("a", 32)
	_, err = store.NextNodeAction(ctx, identity, live.Epoch, session)
	check(err)
	check(store.Report(ctx, identity, instance.ID, fleet.PhaseReport{Epoch: live.Epoch, Session: session, From: "fetching", To: "loading",
		Fetched: progress.Fetched}))
	nodeRoutes := http.NewServeMux()
	nodeRoutes.Handle("/", New(store, nil, nil).Handler())
	nodeRoutes.HandleFunc("POST /fixture/engine-tick", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+credential.Token {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if err := reportScalingNode(r.Context(), store, identity, session, liveHardware); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	nodeRoutes.HandleFunc("POST /fixture/complete-import", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+credential.Token {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		advance()
		select {
		case err := <-importResult:
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(nodeRoutes)
	defer server.Close()
	command := exec.CommandContext(ctx, "node", "../../scripts/nodes-browser.cjs")
	command.Env = append(os.Environ(), "FLEET_NODES_ORIGIN="+server.URL, "FLEET_NODES_ADMIN="+credential.Token,
		"FLEET_NODES_IMPORT="+incomingDigest, "FLEET_NODES_LIFECYCLE_INSTANCE="+instance.ID)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("node browser: %v\n%s", err, output)
	}
	t.Log(string(output))
	check(<-blockResult)
	completed, err := store.Instance(ctx, admin, instance.ID)
	check(err)
	if completed.State != "evicted" || completed.ProbeMS == nil || *completed.ProbeMS != 5 || completed.Active != 0 {
		t.Fatalf("unexpected lifecycle readback: %+v", completed)
	}

	scalingAdmin := fleet.Identity{Tenant: "scaling-workbench", Actor: "fleet-admin", Role: "admin"}
	scalingCredential, err := store.Provision(ctx, scalingAdmin, time.Hour)
	check(err)
	scalingApp, err := store.Provision(ctx, fleet.Identity{Tenant: scalingAdmin.Tenant, Actor: "service-app", Role: "application"}, time.Hour)
	check(err)
	scalingPack, err := store.RegisterPack(ctx, scalingAdmin, manifest)
	check(err)
	var scalingNodes []fleet.Identity
	for _, name := range []string{"replica-a", "replica-b"} {
		_, err := store.ConfigureNode(ctx, scalingAdmin, name, "http://127.0.0.1:8383", 0)
		check(err)
		scalingNodes = append(scalingNodes, fleet.Identity{Tenant: scalingAdmin.Tenant, Actor: name, Role: "node"})
	}
	hardware := fleet.Hardware{Engine: "fixture-llama", Device: "Fixture CPU", RAM: 1 << 30, Disk: 2 << 30}
	for _, node := range scalingNodes {
		check(store.Heartbeat(ctx, node, 1, session, hardware))
	}
	_, err = store.PutPool(ctx, scalingAdmin, fleet.CapacityPool{Name: "replicas", Pack: scalingPack.Digest, Engine: hardware.Engine,
		Domain: "local", Nodes: []string{"replica-a", "replica-b"}, AllowCPU: true, Max: 1, WindowMS: 1000,
		CooldownMS: 2000, MaxContext: 2048, Tariff: fleet.Tariff{Revision: 1, InputMicros: 1000000, OutputMicros: 2000000}})
	check(err)
	_, err = store.PutServiceClass(ctx, scalingAdmin, fleet.ServiceClass{Name: "service-demo", Enabled: true, Priority: "interactive",
		QueueMS: 4000, TTFTMS: 1000, InputBudget: 2048, OutputBudget: 256, Domain: "local", Pools: []string{"replicas"}})
	check(err)
	now := time.Now()
	mux := http.NewServeMux()
	mux.Handle("/", New(store, nil, nil).Handler())
	mux.HandleFunc("POST /fixture/scaling-tick", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+scalingCredential.Token {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		now = now.Add(2100 * time.Millisecond)
		for _, node := range scalingNodes {
			err := reportScalingNode(r.Context(), store, node, session, hardware)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		if err := store.ReconcilePools(r.Context(), now); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	scalingServer := httptest.NewServer(mux)
	defer scalingServer.Close()
	command = exec.CommandContext(ctx, "node", "../../scripts/scaling-browser.cjs")
	command.Env = append(os.Environ(), "FLEET_NODES_ORIGIN="+scalingServer.URL, "FLEET_NODES_ADMIN="+scalingCredential.Token,
		"FLEET_NODES_APP="+scalingApp.Token)
	output, err = command.CombinedOutput()
	if err != nil {
		t.Fatalf("scaling browser: %v\n%s", err, output)
	}
	t.Log(string(output))
}

func reportScalingNode(ctx context.Context, store *fleet.Store, node fleet.Identity, session string, hardware fleet.Hardware) error {
	if err := store.Heartbeat(ctx, node, 1, session, hardware); err != nil {
		return err
	}
	instance, err := store.NextNodeAction(ctx, node, 1, session)
	if err != nil || instance.ID == "" {
		return err
	}
	report := fleet.PhaseReport{Epoch: 1, Session: session, From: instance.State}
	if instance.State == "evicting" {
		report.To = "evicted"
		return store.Report(ctx, node, instance.ID, report)
	}
	if instance.State == "fetching" {
		report.To, report.Fetched = "loading", 27
		if err := store.Report(ctx, node, instance.ID, report); err != nil {
			return err
		}
	}
	probe := 5
	return store.Report(ctx, node, instance.ID, fleet.PhaseReport{Epoch: 1, Session: session, From: "loading", To: "ready",
		Engine: hardware.Engine, ProbeMS: &probe})
}
