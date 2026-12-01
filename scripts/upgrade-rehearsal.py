"""Rehearse a previous released binary, schema migration, and independent database restore."""

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import threading
import time
import urllib.error

from rehearsal import check, close_process, fetch, loopback, wait_until


class ReplayEngine(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path != "/dispatch" or not self.headers.get("X-Fleet-Permit") or not body:
            self.send_error(400)
            return
        self.server.invocations += 1
        request = json.loads(body)
        message = request["messages"][0]["content"]
        if message == "Reject this fixture request":
            self.send_error(503)
            return
        if message == "Hold the fixture slot":
            self.server.release_slot.wait(45)
            return
        if request.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"First "}}]}\n\n')
            self.wfile.flush()
            time.sleep(2)
            if message != "Interrupt this fixture stream":
                try:
                    self.wfile.write(b'data: {"choices":[{"delta":{"content":"second"}}]}\n\n'
                                     b'data: {"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":2}}\n\n'
                                     b'data: [DONE]\n\n')
                except (BrokenPipeError, ConnectionResetError):
                    pass
            return
        result = json.dumps({"choices": [{"message": {"content": "4"}}],
                             "usage": {"prompt_tokens": 9, "completion_tokens": 1}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(result)))
        self.end_headers()
        self.wfile.write(result)

    def log_message(self, *args):
        pass


def run(args):
    root = Path(args.fixture).resolve()
    legacy = Path(args.previous).resolve(strict=True)
    current = root / ("fleet-new.exe" if os.name == "nt" else "fleet-new")
    output = Path(args.evidence).resolve()
    subprocess.run(["go", "build", "-trimpath", "-o", str(current), "./cmd/fleet"], check=True)
    source_dsn, restore_dsn = os.environ["FLEET_TEST_DSN"], os.environ["FLEET_RESTORE_DSN"]
    match = re.fullmatch(r"fleet_test:[0-9a-f]+@tcp\(127\.0\.0\.1:(\d+)\)/fleet_test", source_dsn)
    check(match is not None, "upgrade rehearsal requires the disposable database runner")
    mysql_dir = Path(args.mysql_bin).resolve(strict=True)
    mysql = mysql_dir / ("mysql.exe" if os.name == "nt" else "mysql")
    dump = mysql_dir / ("mysqldump.exe" if os.name == "nt" else "mysqldump")
    sql_options = ["--no-defaults", "--user=fleet_test", "--protocol=TCP", "--host=127.0.0.1", "--port=" + match[1]]
    env = dict(os.environ, FLEET_MYSQL_DSN=source_dsn)

    def cli(binary, *words, extra=None):
        return subprocess.check_output([str(binary), *map(str, words)], env=env | (extra or {}), timeout=60).strip()

    def sql(database, statement):
        return subprocess.check_output([str(mysql), *sql_options, "--batch", "--skip-column-names", "--database=" + database,
                                        "--execute=" + statement], timeout=45).decode().strip()

    def token(actor, role):
        return json.loads(cli(legacy, "provision", "-tenant", "upgrade", "-actor", actor, "-role", role))["token"]

    services = []

    def serve(binary, registry, dsn):
        address = loopback()
        process = subprocess.Popen([str(binary), "serve", "-listen", address, "-registry", str(registry)],
                                   env=env | {"FLEET_MYSQL_DSN": dsn},
                                   creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        services.append(process)
        origin = "http://" + address

        def ready():
            if process.poll() is not None:
                raise RuntimeError("control plane exited before readiness")
            try:
                return api(origin, "/api/health", "")["status"] == "ready"
            except OSError:
                return False

        wait_until("control-plane readiness", ready, 30)
        return process, origin

    def api(origin, path, credential, body=None, headers=None):
        with fetch(origin, path, credential, body, headers) as response:
            return json.load(response)

    def receipt(origin, identifier, credential):
        record = api(origin, "/api/requests/" + identifier, credential)
        return record if record.get("ended_at") else None

    engine = ThreadingHTTPServer(("127.0.0.1", 0), ReplayEngine)
    engine.invocations = 0
    engine.release_slot = threading.Event()
    thread = threading.Thread(target=engine.serve_forever, daemon=True)
    thread.start()
    stop_heartbeat = threading.Event()
    heartbeat_thread = None
    try:
        previous_version = cli(legacy, "version").decode()
        version = re.fullmatch(r"v1\.(0|1)\.0 \([0-9a-f]{40}\)", previous_version)
        check(version is not None or args.previous_schema > 0, "specify the prior schema for a source snapshot")
        previous_schema = args.previous_schema or (2 + int(version[1]))
        cli(legacy, "migrate")
        before_schema = sql("fleet_test", "SELECT version FROM schema_migrations")
        check(int(before_schema) == previous_schema, "previous binary installed an unexpected schema")
        env["FLEET_DISPATCH_KEY"] = cli(legacy, "secret").decode()
        admin, app, node = token("operator", "admin"), token("app", "application"), token("node-old", "node")
        source = root / "package"
        source.mkdir()
        weight = b"GGUF\x03\x00\x00\x00" + b"upgrade replay header"
        (source / "model.gguf").write_bytes(weight)
        (source / "manifest.json").write_bytes(cli(legacy, "manifest", "-dir", source, "-model", "upgrade-fixture", "-version", "old",
            "-license", "Apache-2.0", "-quantization", "replay", "-cpu-allowed", "-context", 256, "-ram", 128 << 20,
            "-kv-per-token", 1024, "-probe-prompt", "say 4", "-probe-expect", "4"))
        registry = root / "registry"
        pack = json.loads(cli(legacy, "import", "-dir", source, "-registry", registry, "-accept-license", "Apache-2.0",
                              extra={"FLEET_TOKEN": admin}))["pack"]["digest"]
        legacy_control, old_origin = serve(legacy, registry, source_dsn)
        api(old_origin, "/api/nodes/node-old", admin, {"endpoint": f"http://127.0.0.1:{engine.server_port}", "expected_epoch": 0})
        session = "1" * 32
        identity = {"epoch": 1, "session": session}
        def heartbeat(origin):
            api(origin, "/api/node/heartbeat", node, identity | {"hardware": {"engine": "fixture-engine", "device": "fixture CPU",
                "ram_bytes": 1 << 30, "disk_free_bytes": 2 << 30}})

        heartbeat(old_origin)
        item = api(old_origin, "/api/instances", admin, {"node": "node-old", "node_epoch": 1, "pack": pack, "allow_cpu": True})
        work = api(old_origin, "/api/node/actions", node, identity)
        check(work["id"] == item["id"] and work["state"] == "fetching", "previous node did not claim deployment")
        path = "/api/node/instances/" + item["id"]
        phase = {"node_epoch": 1, "session": session}
        api(old_origin, path, node, phase | {"from": "fetching", "to": "loading", "fetched_bytes": len(weight)})
        api(old_origin, path, node, phase | {"from": "loading", "to": "ready", "probe_ms": 5, "engine_ref": "fixture-engine"})
        route_path = "/api/routes/upgrade-fixture"
        api(old_origin, route_path, admin, {"expected_revision": 0, "weights": [{"pack": pack, "percent": 100}]})
        chat = {"model": "upgrade-fixture", "messages": [{"role": "user", "content": "What is 2 plus 2?"}], "max_tokens": 8}
        chat_path = "/v1/chat/completions"
        key = {"X-Request-ID": "old-committed-response"}
        with fetch(old_origin, chat_path, app, chat, key) as response:
            request_id = response.headers["X-Fleet-Request"]
            check(json.load(response)["choices"][0]["message"]["content"] == "4", "old HTTP result changed")
        before = wait_until("previous binary request settlement", lambda: receipt(old_origin, request_id, app))
        check(before["state"] == "completed" and before["generated_tokens"] == 1, "old receipt was never committed")
        if previous_schema == 9:
            migration_path = "/api/capacity/legacy-routes/upgrade-fixture"
            preview = api(old_origin, migration_path, admin, {"transfer_domain": "local"})
            adopted = api(old_origin, migration_path, admin, {"transfer_domain": "local", "preview_sha256": preview["preview_sha256"]})
            adopted_pool = adopted["fixed_pools"][0]["configuration"]["pool"]
            api(old_origin, "/api/capacity/classes/history", admin, {"enabled": True, "priority": "interactive", "max_queue_ms": 15000,
                "target_ttft_ms": 1000, "input_budget": 4096, "output_budget": 256, "transfer_domain": "local",
                "pools": [adopted_pool], "applications": ["history", "app"]})
            api(old_origin, "/api/applications", admin, {"app": "history", "owner": "operator", "service_class": "history",
                "models": ["upgrade-fixture"], "requests_per_minute": 30, "monthly_tokens": 1000})
            managed = api(old_origin, "/api/applications/history/keys", admin, {"lifetime_hours": 1})
            revoked = api(old_origin, "/api/applications/history/keys", admin, {"lifetime_hours": 1})
            with urllib.request.urlopen(urllib.request.Request(old_origin + "/api/applications/history/keys/" + revoked["id"],
                    method="DELETE", headers={"Authorization": "Bearer " + admin}), timeout=10):
                pass
            with fetch(old_origin, chat_path, managed["token"], chat, {"X-Request-ID": "old-managed"}) as response:
                old_managed_id = response.headers["X-Fleet-Request"]
                check(json.load(response)["choices"][0]["message"]["content"] == "4", "managed receipt missing")
            budget_path = "/api/applications/history/budget"
            wait_until("V4 managed settlement", lambda: api(old_origin, budget_path, admin)["settled_tokens"] == 10)
            deadline = datetime.now(timezone.utc) + timedelta(seconds=150)
            pending = api(old_origin, "/inference/reservations", app, {"service_class": "history", "model": "upgrade-fixture",
                "input_tokens": 128, "max_output_tokens": 8, "deadline": deadline.isoformat(), "allowed_fallbacks": []},
                {"Idempotency-Key": "unfinished-v4"})
            check(pending["state"] == "reserved", "missing V4 reservation")
            close_process(legacy_control)
            backup = root / "v4.sql"
            with backup.open("wb") as stream:
                subprocess.run([str(dump), *sql_options, "--single-transaction", "--hex-blob", "--no-tablespaces", "fleet_test"],
                               stdout=stream, check=True, timeout=60)
            with backup.open("rb") as stream:
                subprocess.run([str(mysql), *sql_options, "--database=fleet_restore"], stdin=stream, check=True, timeout=60)
            check(sql("fleet_restore", "SELECT version FROM schema_migrations") == "9", "backup must originate from V4")
            restored_registry = root / "restored-registry"
            shutil.copytree(registry, restored_registry)
            for db_name, dsn, depot in (("fleet_test", source_dsn, registry), ("fleet_restore", restore_dsn, restored_registry)):
                cli(current, "migrate", extra={"FLEET_MYSQL_DSN": dsn})
                check(sql(db_name, "SELECT version FROM schema_migrations") == "12", "V5 migration incomplete")
                control, origin = serve(current, depot, dsn)
                heartbeat(origin)
                old_record = api(origin, "/api/requests/" + request_id, app)
                check(old_record["id"] == request_id and old_record["instance"] == item["id"] and old_record["pack"] == pack
                      and old_record["generated_tokens"] == before["generated_tokens"], "historical binding changed")
                check(api(origin, budget_path, admin)["settled_tokens"] == 10, "old application balance changed")
                try:
                    request = urllib.request.Request(origin + chat_path, method="POST",
                                                     headers={"Authorization": "Bearer " + revoked["token"]})
                    with urllib.request.urlopen(request, timeout=10):
                        pass
                    raise RuntimeError("revoked V4 credential could dispatch")
                except urllib.error.HTTPError as error:
                    check(error.code == 401, "revocation response changed")
                    error.close()
                check(sql(db_name, "SELECT COUNT(*) FROM fleet_app_requests WHERE request_id='" + old_managed_id +
                          "' AND key_id='" + managed["id"] + "' AND charged_tokens=10") == "1", "managed attribution changed")
                pending_id = pending["reservation_id"]
                check(api(origin, "/inference/reservations/" + pending_id, app)["state"] == "reserved", "unfinished task lost")
                with fetch(origin, chat_path, app, chat, {"X-Fleet-Reservation": pending_id, "X-Request-ID": "finish-v4"}) as done:
                    check(json.load(done)["choices"][0]["message"]["content"] == "4", "V4 task could not finish")
                wait_until("resumed V4 settlement", lambda: api(origin, "/inference/reservations/" + pending_id, app)["state"] == "released")
                close_process(control)
            evidence = {"previous_binary": previous_version, "before_schema": 9, "after_schema": 12, "restore_schema": 12,
                        "backup_sha256": hashlib.sha256(backup.read_bytes()).hexdigest(), "pack": pack, "instance": item["id"],
                        "legacy_request": request_id, "managed_request": old_managed_id, "charged_tokens": 10,
                        "revoked_key_http": 401, "resumed_reservation": pending_id, "copies_verified": ["source", "restored"]}
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
            print(json.dumps(evidence))
            return
        close_process(legacy_control)
        cli(current, "migrate")
        schema = sql("fleet_test", "SELECT version FROM schema_migrations")
        check(schema == "12", "current schema migration incomplete")
        latest_control, origin = serve(current, registry, source_dsn)

        def verify(origin):
            historical = api(origin, "/api/requests/" + request_id, app)
            check(historical["id"] == before["id"] and historical["pack"] == pack and historical["instance"] == item["id"] and
                  historical["generated_tokens"] == before["generated_tokens"] and historical["state"] == "completed" and
                  historical["attempt"] == {"model_version": "old", "execution": "cpu",
                                            "engine_ref": "fixture-engine" if previous_schema >= 3 else None}, "old request binding changed")
            check(api(origin, route_path, admin)["revision"] == 1, "old route revision changed")
            try:
                api(origin, chat_path, app, chat, key)
                raise RuntimeError("retry was redispatched")
            except urllib.error.HTTPError as error:
                with error:
                    replay = json.load(error)
                    check(error.code == 409 and replay["request"]["id"] == request_id, "same-key receipt changed after migration")
            return historical

        verify(origin)
        legacy_path = "/api/capacity/legacy-routes/upgrade-fixture"
        preview = api(origin, legacy_path, admin, {"transfer_domain": "local"})
        check(preview["legacy_request_count"] == 1 and not preview["conflicts"] and not preview["pending_request_count"],
              f"migration preflight did not match the live records: {preview}")
        adoption = api(origin, legacy_path, admin, {"transfer_domain": "local", "preview_sha256": preview["preview_sha256"]})
        candidate = adoption["fixed_pools"][0]
        pool = candidate["configuration"]
        check(pool["max_replicas"] == pool["min_replicas"] == 1 and candidate["verified_instances"] == [item["id"]],
              "fixed pool did not reuse the verified legacy instance")
        api(origin, "/api/capacity/classes/standard", admin, {"service_class_rev": 0, "enabled": True,
            "priority": "interactive", "max_queue_ms": 20000, "target_ttft_ms": 1000, "input_budget": 4096,
            "output_budget": 256, "transfer_domain": "local", "applications": ["app"], "pools": [pool["pool"]], "fallbacks": []})
        browser_script = os.getenv("FLEET_TEST_BROWSER_SCRIPT")
        prior_windows = []
        if browser_script:
            prior_windows = wait_until("scaling sample before controller shutdown", lambda: api(origin, "/api/capacity", admin)["windows"], 20)
        start = datetime.now(timezone.utc)
        reservation = api(origin, "/inference/reservations", app, {"service_class": "standard", "model": "upgrade-fixture",
            "input_tokens": 128, "max_output_tokens": 8, "deadline": (start + timedelta(seconds=35)).isoformat(),
            "allowed_fallbacks": []}, {"Idempotency-Key": "resume-after-first-write"})
        reservation_path = "/inference/reservations/" + reservation["reservation_id"]
        close_process(latest_control)
        recovered_control, recovered_origin = serve(current, registry, source_dsn)
        check(api(recovered_origin, reservation_path, app)["state"] == "reserved", "orphaned reservation was lost after restart")
        cancelled = api(recovered_origin, reservation_path + "/cancel", app, {})
        check(cancelled["state"] == "cancelled" and not cancelled.get("usage"), "queued cancellation should release with no usage")
        verify(recovered_origin)
        heartbeat(recovered_origin)
        close_process(recovered_control)
        backup = root / "fleet.sql"
        with backup.open("wb") as sql_dump:
            subprocess.run([str(dump), *sql_options, "--single-transaction", "--hex-blob", "--no-tablespaces", "fleet_test"],
                           stdout=sql_dump, check=True, timeout=60)
        with backup.open("rb") as sql_dump:
            subprocess.run([str(mysql), *sql_options, "--database=fleet_restore"], stdin=sql_dump, check=True, timeout=60)
        restored_registry = root / "restored-registry"
        shutil.copytree(registry, restored_registry)
        copied = restored_registry / pack / "model.gguf"
        check(copied.read_bytes() == weight, "restored registry hash changed")
        if browser_script:
            # A stopped controller leaves committed samples without filling the outage with zeros.
            time.sleep(pool["window_ms"] * 3 / 1000)
        _, restored_origin = serve(current, restored_registry, restore_dsn)
        if browser_script:
            heartbeat(restored_origin)
            heartbeat_errors = []

            def keep_node_ready():
                while not stop_heartbeat.wait(3):
                    try:
                        heartbeat(restored_origin)
                    except OSError as error:
                        heartbeat_errors.append(str(error))
                        return

            heartbeat_thread = threading.Thread(target=keep_node_ready, daemon=True)
            heartbeat_thread.start()
        verify(restored_origin)
        check(api(restored_origin, reservation_path, app) == cancelled, "restored reservation receipt differs from original")
        plan = api(restored_origin, "/api/capacity/plan", admin, {"pool": pool["pool"], "fixed_replicas": 1, "elastic_maximum": 1,
            "from": start.isoformat(), "until": (start + timedelta(minutes=1)).isoformat()})
        check(len(plan["samples"]) == 1 and plan["fixed"]["cancelled"] == plan["elastic"]["cancelled"] == 1,
              "planning could not replay a recovered cancellation")
        count = sql("fleet_restore", "SELECT COUNT(*) FROM inference_requests")
        attempts = sql("fleet_restore", "SELECT COUNT(*) FROM inference_attempts")
        check(count == attempts == "1" and engine.invocations == 1, "migration or recovery caused duplicate dispatch")
        result = {"previous_binary": previous_version, "mysql": sql("fleet_restore", "SELECT VERSION()"),
                  "before_schema": int(before_schema), "after_schema": int(schema),
                  "restored_schema": int(sql("fleet_restore", "SELECT version FROM schema_migrations")),
                  "request_id": request_id, "instance_id": item["id"], "pack": pack, "route_revision": 1,
                  "restored_model_sha256": hashlib.sha256(weight).hexdigest(), "restored_requests": int(count),
                  "restored_attempts": int(attempts), "dispatch_count": engine.invocations, "backend": "local recorded HTTP fixture",
                  "preflight": preview, "recovered_reservation": cancelled, "replay_trace_sha256": plan["trace_sha256"]}
        if browser_script:
            cli(current, "provision", "-tenant", "upgrade-companion", "-actor", "fair-fixture", "-role", "admin",
                extra={"FLEET_MYSQL_DSN": restore_dsn})
            scheduler_group = root / "scheduler-group.json"
            scheduler_group.write_text(json.dumps({"group": "upgrade-acceptance", "dispatch_limit_per_second": 10,
                "members": [{"tenant": "upgrade", "weight": 60}, {"tenant": "upgrade-companion", "weight": 40}]}), encoding="utf-8")
            cli(current, "fair-group", "-file", scheduler_group, extra={"FLEET_MYSQL_DSN": restore_dsn})
            wait_until("scaling sample after controller restart", lambda: any(
                row["window_start"] > prior_windows[0]["window_start"] for row in api(restored_origin, "/api/capacity", admin)["windows"]), 20)
            profiles = []
            for device, samples, cold, warm in (("Fixture CPU A", 3, 500, 45), ("Fixture CPU B", 5, 800, 85)):
                profile = api(restored_origin, "/api/capacity/profiles", admin, {"pack": pack, "engine": "fixture-engine",
                    "device": device, "source": "measured", "slots": 1, "samples": samples, "cold_ms": cold, "warm_ms": warm,
                    "prefill_tokens_per_second": 300, "decode_tokens_per_second": 72, "fixture_digest": hashlib.sha256(device.encode()).hexdigest(),
                    "measured_at": start.isoformat()})
                profiles.append(profile["profile_id"])
            work = api(restored_origin, "/api/node/actions", node, identity)
            if work and work.get("id") == item["id"] and work.get("state") == "fetching":
                api(restored_origin, path, node, phase | {"from": "fetching", "to": "loading", "fetched_bytes": len(weight)})
                api(restored_origin, path, node, phase | {"from": "loading", "to": "ready", "probe_ms": 5, "engine_ref": "fixture-engine"})
            canary_source = root / "canary-package"
            canary_source.mkdir()
            canary_weight = weight + b" canary"
            (canary_source / "model.gguf").write_bytes(canary_weight)
            (canary_source / "manifest.json").write_bytes(cli(current, "manifest", "-dir", canary_source, "-model", "upgrade-fixture",
                "-version", "candidate", "-license", "Apache-2.0", "-quantization", "replay", "-cpu-allowed", "-context", 256,
                "-ram", 128 << 20, "-kv-per-token", 1024, "-probe-prompt", "say 4", "-probe-expect", "4"))
            canary_pack = json.loads(cli(current, "import", "-dir", canary_source, "-registry", restored_registry, "-accept-license", "Apache-2.0",
                extra={"FLEET_TOKEN": admin, "FLEET_MYSQL_DSN": restore_dsn}))["pack"]["digest"]
            canary_instance = api(restored_origin, "/api/instances", admin,
                {"node": "node-old", "node_epoch": 1, "pack": canary_pack, "allow_cpu": True})
            work = api(restored_origin, "/api/node/actions", node, identity)
            check(work["id"] == canary_instance["id"] and work["state"] == "fetching", f"node did not claim canary: {work}")
            canary_path = "/api/node/instances/" + canary_instance["id"]
            api(restored_origin, canary_path, node, phase | {"from": "fetching", "to": "loading", "fetched_bytes": len(canary_weight)})
            api(restored_origin, canary_path, node, phase | {"from": "loading", "to": "ready", "probe_ms": 11, "engine_ref": "fixture-engine"})
            browser_result = subprocess.run(["node", browser_script], capture_output=True, text=True,
                                            timeout=180 if os.getenv("V3_QA_DIR") else 110,
                env=os.environ | {"FLEET_BROWSER_ORIGIN": restored_origin, "FLEET_BROWSER_ADMIN": admin, "FLEET_BROWSER_APP": app,
                    "FLEET_BROWSER_POOL": pool["pool"], "FLEET_BROWSER_FROM": start.isoformat(),
                    "FLEET_BROWSER_UNTIL": (start + timedelta(minutes=1)).isoformat(), "FLEET_BROWSER_RESERVATION": reservation_path.rsplit("/", 1)[1],
                    "FLEET_BROWSER_PROFILES": json.dumps(profiles), "FLEET_BROWSER_REQUEST": request_id, "FLEET_BROWSER_INSTANCE": item["id"],
                    "FLEET_BROWSER_BASE_PACK": pack, "FLEET_BROWSER_CANARY_PACK": canary_pack, "FLEET_BROWSER_CANARY_INSTANCE": canary_instance["id"]})
            check(browser_result.returncode == 0, browser_result.stderr)
            check(not heartbeat_errors, f"fixture node heartbeat failed: {heartbeat_errors}")
            result["browser"] = json.loads(browser_result.stdout)
            result["browser"]["additional_dispatch_count"] = engine.invocations - result["dispatch_count"]
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, indent=2))
    finally:
        stop_heartbeat.set()
        if heartbeat_thread:
            heartbeat_thread.join(timeout=3)
        engine.release_slot.set()
        for service in reversed(services):
            close_process(service)
        engine.shutdown()
        engine.server_close()
        thread.join(timeout=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("fixture", "previous", "mysql-bin", "evidence"):
        parser.add_argument("--" + argument, required=True)
    parser.add_argument("--previous-schema", type=int, default=0)
    run(parser.parse_args())
