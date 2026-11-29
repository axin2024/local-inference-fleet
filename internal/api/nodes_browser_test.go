package api

import (
	"context"
	"database/sql"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	live := register("live-cpu")
	protected := []string{pack.Digest}
	report(live.ID, live, fleet.Hardware{Engine: "fixture-llama", Device: "Fixture CPU", RAM: 1 << 30, Disk: 2 << 30,
		ProtectedPacks: &protected})
	instance, err := store.Deploy(ctx, admin, fleet.Deployment{Node: live.ID, Epoch: live.Epoch, Pack: pack.Digest, AllowCPU: true})
	check(err)
	identity := fleet.Identity{Tenant: admin.Tenant, Actor: live.ID, Role: "node"}
	session := strings.Repeat("a", 32)
	_, err = store.NextNodeAction(ctx, identity, live.Epoch, session)
	check(err)
	check(store.Report(ctx, identity, instance.ID, fleet.PhaseReport{Epoch: live.Epoch, Session: session, From: "fetching", To: "loading",
		Fetched: progress.Fetched}))
	server := httptest.NewServer(New(store, nil, nil).Handler())
	defer server.Close()
	command := exec.CommandContext(ctx, "node", "../../scripts/nodes-browser.cjs")
	command.Env = append(os.Environ(), "FLEET_NODES_ORIGIN="+server.URL, "FLEET_NODES_ADMIN="+credential.Token)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("node browser: %v\n%s", err, output)
	}
	t.Log(string(output))
}
