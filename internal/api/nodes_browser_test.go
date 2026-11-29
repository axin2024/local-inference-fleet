package api

import (
	"context"
	"database/sql"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/axin2024/local-inference-fleet/internal/fleet"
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
	report("live-cpu", register("live-cpu"), fleet.Hardware{Engine: "fixture-llama", Device: "Fixture CPU", RAM: 1 << 30, Disk: 2 << 30})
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
