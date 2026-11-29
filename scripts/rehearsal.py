"""Exercise two independent node caches and llama-server processes via HTTP."""

import argparse
import concurrent.futures
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
import urllib.error
import urllib.request
import uuid

MODEL = "showcase"
TENANT = "rehearsal"


def check(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def loopback():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def wait_until(description, action, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = action()
        if result:
            return result
        time.sleep(0.25)
    raise RuntimeError(f"timed out waiting for {description}")


def fetch(origin, path, token="", body=None, headers=None):
    request = urllib.request.Request(origin + path, data=None if body is None else json.dumps(body).encode())
    if token:
        request.add_header("Authorization", "Bearer " + token)
    if body is not None:
        request.add_header("Content-Type", "application/json")
    for key, value in (headers or {}).items():
        request.add_header(key, value)
    return urllib.request.urlopen(request, timeout=65)


def close_process(process):
    if process.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(["taskkill.exe", "/PID", str(process.pid), "/T", "/F"],
                       capture_output=True, check=False, timeout=10)
    else:
        process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)


def run(args):
    root = Path(args.fixture).resolve()
    output = Path(args.evidence).resolve()
    exe = root / ("fleet.exe" if os.name == "nt" else "fleet")
    subprocess.run(["go", "build", "-trimpath", "-o", str(exe), "./cmd/fleet"], check=True)
    env = dict(os.environ, FLEET_MYSQL_DSN=os.environ["FLEET_TEST_DSN"])
    processes = []

    def cli(*words, extra=None):
        return subprocess.check_output([str(exe), *map(str, words)], env=env | (extra or {}), timeout=120).strip()

    def service(name, *words, extra=None):
        log = (output.parent / (output.stem + "-" + name + ".log")).open("wb")
        try:
            process = subprocess.Popen([str(exe), *map(str, words)], env=env | (extra or {}),
                                       stdout=log, stderr=subprocess.STDOUT,
                                       creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        finally:
            log.close()
        processes.append(process)
        return process

    def credentials(actor, role, tenant=TENANT):
        return json.loads(cli("provision", "-tenant", tenant, "-actor", actor, "-role", role))["token"]

    output.parent.mkdir(parents=True, exist_ok=True)
    try:
        cli("migrate", "-steps", 1)
        admin = credentials("operator", "admin")
        cli("migrate")
        app = credentials("runner", "application")
        outsider = credentials("runner", "application", "outsider")
        env["FLEET_DISPATCH_KEY"] = cli("secret").decode()
        control = loopback()
        origin = "http://" + control
        registry = root / "registry"
        service("control", "serve", "-listen", control, "-registry", registry)

        def api(path, body=None, token=admin):
            with fetch(origin, path, token, body) as response:
                return json.load(response)

        def status(path, body, expected, token=admin, headers=None):
            try:
                with fetch(origin, path, token, body, headers) as response:
                    code = response.status
            except urllib.error.HTTPError as error:
                code = error.code
                error.close()
            check(code == expected, f"{path} returned HTTP {code}, expected {expected}")

        def health():
            try:
                return api("/api/health")["status"] == "ready"
            except OSError:
                check(processes[0].poll() is None, "control process exited")
                return False

        wait_until("control plane", health)
        check(api("/api/identity")["tenant"] == TENANT, "pre-migration token became invalid")
        for node in ("node-a", "node-b"):
            address = loopback()
            registered = api("/api/nodes/" + node, {"endpoint": "http://" + address, "expected_epoch": 0})
            check(registered["epoch"] == 1, "unexpected epoch")
            secret = cli("node-key", "-tenant", TENANT, "-id", node).decode()
            service(node, "node", "-tenant", TENANT, "-id", node, "-listen", address, "-authority", origin,
                    "-cache", root / node, "-engine", Path(args.engine).resolve(), "-engine-version", args.engine_version,
                    "-ram", 3 << 30, "-threads", args.threads,
                    extra={"FLEET_NODE_DISPATCH_KEY": secret, "FLEET_NODE_TOKEN": credentials(node, "node")})
        wait_until("two empty cache protection snapshots", lambda: sum(
            n["available"] and n.get("protected_cache_packs") == [] for n in api("/api/nodes")) == 2)

        def build_pack(version, source, quantization, expected):
            source_dir = root / version
            source_dir.mkdir()
            target = source_dir / "model.gguf"
            try:
                os.link(Path(source).resolve(), target)
            except OSError:
                shutil.copyfile(source, target)
            manifest = cli("manifest", "-dir", source_dir, "-model", MODEL, "-version", version,
                           "-license", args.license, "-quantization", quantization, "-cpu-allowed",
                           "-context", 2048, "-ram", 1100 * 1048576, "-kv-per-token", 65536,
                           "-probe-prompt", "What is 2 plus 2? Reply with the single digit only.", "-probe-expect", expected)
            (source_dir / "manifest.json").write_bytes(manifest + b"\n")
            return json.loads(cli("import", "-dir", source_dir, "-registry", registry, "-accept-license", args.license,
                                  extra={"FLEET_TOKEN": admin}))["pack"]

        def deploy(node, pack):
            return api("/api/instances", {"node": node, "node_epoch": 1, "pack": pack, "allow_cpu": True})["id"]

        def instance(identifier, target):
            def observe():
                item = next(i for i in api("/api/instances") if i["id"] == identifier)
                if item["state"] == "failed" and target != "failed":
                    raise RuntimeError(f"instance {identifier} failed: {item.get('failure')}")
                return item if item["state"] == target else None
            return wait_until(f"{identifier} {target}", observe)

        def roll(expected, weights=None, rollback=None):
            body = {"expected_revision": expected, "request_key": f"release-{expected}"}
            if weights is not None:
                body["weights"] = [{"pack": key, "percent": weight} for key, weight in weights.items()]
            if rollback:
                body["rollback_revision"] = rollback
            path = "/api/routes/" + MODEL
            current = api(path, body)
            replayed = api(path, body)
            check(replayed["replayed"] and replayed["revision"] == current["revision"], "route replay created another revision")
            return current["revision"]

        def open_chat(prompt, tokens=24, version=None, key=None):
            headers = {"X-Request-ID": key or uuid.uuid4().hex, "X-Fleet-Timeout-Ms": "60000"}
            if version:
                headers["X-Fleet-Version"] = version
            body = {"model": MODEL, "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0, "stream": True, "max_tokens": tokens}
            return fetch(origin, "/v1/chat/completions", app, body, headers)

        def events(response):
            for line in response:
                if not line.startswith(b"data:"):
                    continue
                value = line[5:].strip()
                yield None if value == b"[DONE]" else json.loads(value)

        v1 = build_pack("v1", args.model, args.quantization, "4")
        v2 = build_pack("v2", args.candidate, args.candidate_quantization, "4")
        bad = build_pack("bad-probe", args.candidate, args.candidate_quantization, "sentinel-15d9433fe099")
        selection = {"request_key": "rehearsal-first-pack", "pack": v1["digest"], "engine": args.engine_version,
                     "max_ram_bytes": 1200 * 1048576, "allow_cpu": True,
                     "targets": [{"node": node, "node_epoch": 1} for node in ("node-a", "node-b", "missing-node")]}
        batch = api("/api/deployment-batches", selection)
        replay = api("/api/deployment-batches", selection)
        check(replay["replayed"] and replay["id"] == batch["id"] and replay["items"] == batch["items"], "deployment replay changed selection")
        check(batch["items"][2]["error_kind"] == "not-found" and len(batch["items"]) == 3, "missing target lost its per-node decision")
        first, replica = [item["instance"]["id"] for item in batch["items"][:2]]
        ready = [instance(first, "ready"), instance(replica, "ready")]
        size = v1["manifest"]["files"][0]["bytes"]
        import_receipt = next(pack["import_receipt"] for pack in api("/api/packs") if pack["digest"] == v1["digest"])
        check(import_receipt["fetched_bytes"] == size and import_receipt["reused_bytes"] == import_receipt["remaining_bytes"] == 0,
              "registry import receipt did not track the verified file")
        check(all(item["fetched_bytes"] == size and item["reused_bytes"] == 0 for item in ready),
              "initial node transfer receipt did not track the verified file")

        def protected_cache():
            nodes = {item["id"]: item.get("protected_cache_packs") for item in api("/api/nodes") if item["available"]}
            return nodes if nodes == {"node-a": [v1["digest"]], "node-b": [v1["digest"]]} else None

        protected = wait_until("loaded model protected on both nodes", protected_cache)
        def file_hash(path):
            digest = hashlib.sha256()
            with path.open("rb") as source:
                for chunk in iter(lambda: source.read(1 << 20), b""):
                    digest.update(chunk)
            return digest.hexdigest()
        cache_hashes = {node: file_hash(root / node / v1["digest"] / "model.gguf") for node in ("node-a", "node-b")}
        check(set(cache_hashes.values()) == {v1["manifest"]["files"][0]["sha256"]}, "cached artifact did not match offline import")
        check(roll(0, {v1["digest"]: 100}) == 1, "initial route missing")
        failure = deploy("node-b", bad["digest"])
        check(instance(failure, "failed")["failure"] == "engine-probe-failed", "negative probe failed incorrectly")
        check(api("/api/routes/" + MODEL)["revision"] == 1, "failed probe changed current route")
        status("/api/routes/" + MODEL, {"expected_revision": 1, "weights": [{"pack": bad["digest"], "percent": 100}]}, 503)
        second = deploy("node-b", v2["digest"])
        ready.append(instance(second, "ready"))

        def sample(prompt, tokens=24, version=None, key=None):
            started = time.monotonic()
            text, count, first_ms, done = [], None, None, False
            with open_chat(prompt, tokens, version, key) as response:
                binding = {key: response.headers[key] for key in
                           ("X-Fleet-Request", "X-Fleet-Node", "X-Fleet-Model-Version", "X-Fleet-Route-Revision", "X-Fleet-Engine")}
                for event in events(response):
                    if event is None:
                        done = True
                        break
                    choice = event.get("choices") or []
                    chunk = (choice[0].get("delta", {}).get("content") or "") if choice else ""
                    if chunk:
                        if first_ms is None:
                            first_ms = (time.monotonic() - started) * 1000
                        text.append(chunk)
                    if event.get("usage"):
                        count = event["usage"]["completion_tokens"]
            check(done and text and first_ms is not None, "incomplete live response")
            return {"request": binding["X-Fleet-Request"], "node": binding["X-Fleet-Node"],
                    "version": binding["X-Fleet-Model-Version"], "route": int(binding["X-Fleet-Route-Revision"]),
                    "engine": binding["X-Fleet-Engine"],
                    "ttft_ms": round(first_ms, 2), "duration_ms": round((time.monotonic() - started) * 1000, 2),
                    "tokens": count, "text": "".join(text)}

        canary_weights = {v1["digest"]: 90, v2["digest"]: 10}
        check(roll(1, canary_weights) == 2, "canary route missing")

        def key_for(digest, purpose):
            for attempts in range(1024):
                candidate = f"{purpose}-{attempts}"
                bucket = int.from_bytes(hashlib.sha256(("runner\0" + candidate).encode()).digest()[:4], "big") % 100
                for target, weight in sorted(canary_weights.items()):
                    if bucket < weight:
                        if target == digest:
                            return candidate
                        break
                    bucket -= weight
            raise RuntimeError("no key selected the expected canary destination")

        canary = [sample("What is 2 plus 2? Reply with the single digit only.", key=key_for(pack["digest"], "canary-" + version))
                  for version, pack in (("v1", v1), ("v2", v2))]
        check([row["version"] for row in canary] == ["v1", "v2"] and all(row["route"] == 2 for row in canary), "canary weights did not dispatch both destinations")

        with open_chat("Write a long numbered list of 100 garden vegetables, filling the available output.", 192,
                       key=key_for(v1["digest"], "old-canary-stream")) as active:
            old_events = events(active)
            check(any(event and event.get("choices") and event["choices"][0].get("delta", {}).get("content")
                      for event in old_events), "old stream did not start")
            check(roll(2, {v2["digest"]: 100}) == 3, "candidate route missing")
            switched = sample("What is 2 plus 2? Reply with the single digit only.")
            check(switched["version"] == "v2" and switched["route"] == 3 and "4" in switched["text"], "candidate answer mismatch")
            check(active.headers["X-Fleet-Model-Version"] == "v1" and any(event is None for event in old_events),
                  "pre-cutover stream did not finish on v1")
        check(roll(3, rollback=1) == 4, "rollback missing")
        restored = sample("What is 2 plus 2? Reply with the single digit only.")
        pinned = sample("What is 3 plus 4? Reply with the single digit only.", version="v2")
        check(restored["version"] == "v1" and pinned["version"] == "v2" and "7" in pinned["text"], "rollback or pin mismatch")
        status("/api/requests/" + pinned["request"], None, 404, outsider)
        def settled(identifier):
            receipt = api("/api/requests/" + identifier, token=app)
            return receipt if receipt.get("ended_at") else None
        receipt = wait_until("persisted request timing and attribution", lambda: settled(pinned["request"]))
        check(receipt["attempt"] == {"model_version": "v2", "execution": "cpu", "engine_ref": args.engine_version} and
              receipt["queue_ms"] is not None and receipt["generation_ms"] is not None, "request receipt lost its frozen attempt")
        status("/api/deployment-batches/" + batch["id"], None, 404, credentials("operator", "operator", "outsider"))
        with open_chat("Continue a numbered list indefinitely, with one complete sentence on each line.", 1024, "v1") as disconnected:
            cancelled_id = disconnected.headers["X-Fleet-Request"]
            check(any(e and e.get("choices") and e["choices"][0].get("delta", {}).get("content") for e in events(disconnected)),
                  "cancellation fixture did not receive a token")
        cancellation = wait_until("client disconnect settlement", lambda: settled(cancelled_id), 30)
        check(cancellation["state"] == "partial" and cancellation["error_kind"] == "client-disconnected" and
              cancellation["output_bytes"] > 0 and cancellation["attempt"]["model_version"] == "v1", "client disconnect changed the bound stream")

        measurements = []
        prompts = [("What is 2 plus 2? Reply with the single digit only.", "4"),
                   ("What is 3 plus 4? Reply with the single digit only.", "7"),
                   ("What is 3 times 3? Reply with the single digit only.", "9")]
        for _ in range(2):
            sample(prompts[0][0], 24, "v1")
            sample(prompts[0][0], 24, "v2")
        start = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            while time.monotonic() - start < args.duration:
                index = len(measurements) // 2
                prompt, answer = prompts[index % len(prompts)]
                job_a = pool.submit(sample, prompt, 24, "v1")
                job_b = pool.submit(sample, prompt, 24, "v2")
                finished = [job_a.result(), job_b.result()]
                for item in finished:
                    item["expected_digit"] = answer
                    item["answer"] = item.pop("text").strip()
                    item["matches"] = item["answer"].rstrip(".") == answer
                    check(item["route"] == 4 and item["engine"] == args.engine_version, "load sample left its pinned revision or engine")
                measurements.extend(finished)
                if (index + 1) % 30 == 0:
                    print(f"recorded {len(measurements)} requests", flush=True)
                time.sleep(max(0, 1.5 - max(item["duration_ms"] for item in finished) / 1000))

        def statistics(version):
            rows = [row for row in measurements if row["version"] == version]
            ordered = sorted(row["ttft_ms"] for row in rows)
            return {"requests": len(rows), "matching_answers": sum(row["matches"] for row in rows),
                    "p95_first_token_ms": ordered[math.ceil(len(ordered) * 0.95) - 1],
                    "generated_tokens": sum(row["tokens"] or 0 for row in rows),
                    "mean_request_ms": round(sum(row["duration_ms"] for row in rows) / len(rows), 2)}

        secs = time.monotonic() - start
        model_stats = {version: statistics(version) for version in ("v1", "v2")}
        for record in model_stats.values():
            record["tokens_per_second_wall"] = round(record["generated_tokens"] / secs, 3)
        fixture_digest = hashlib.sha256(json.dumps({"prompts": prompts, "max_tokens": 24, "concurrency": 2}, sort_keys=True).encode()).hexdigest()
        benchmark_ids = {}
        for version, pack in (("v1", v1), ("v2", v2)):
            benchmark = api("/api/benchmarks", {"pack": pack["digest"], "node": "node-b", "fixture_digest": fixture_digest,
                "result": model_stats[version] | {"version": version, "quantization": pack["manifest"]["quantization"],
                    "model_bytes": pack["manifest"]["files"][0]["bytes"], "hardware": "one CPU host, two logical nodes",
                    "threads_per_engine": args.threads, "duration_s": round(secs, 3), "missing_device_usage": True}})
            benchmark_ids[version] = benchmark["id"]
        exported = api("/api/metrics/export")
        check(exported["hardware"] and all(x["device_usage_ppm"] is None and x["disk_budget_bytes"] is not None
                                            for x in exported["hardware"]), "unknown device sampling was recorded as zero")
        check(set(benchmark_ids.values()).issubset({item["id"] for item in exported["benchmarks"]}), "benchmark rows missing from export")
        summary = {"engine": args.engine_version, "device": "CPU", "threads_per_engine": args.threads,
                   "duration_s": round(secs, 3), "versions": model_stats, "instances": ready,
                   "initial_cache_protection": protected, "import_receipt": import_receipt,
                   "routes": [1, 2, 3, 4], "failed_probe": True, "old_stream_completed": True,
                   "cross_tenant_http_status": 404, "generated_request_count": len(measurements),
                   "engine_names": [n["engine"] for n in api("/api/nodes")], "deployment_batch": batch["id"],
                   "cache_sha256": cache_hashes, "benchmark_ids": benchmark_ids, "benchmark_fixture_sha256": fixture_digest,
                   "warmup_requests": 4, "concurrent_requests": 2, "device_usage_missing": True,
                   "verified_pinned_request": receipt["id"], "canary_requests": [row["request"] for row in canary],
                   "client_disconnect": {"request": cancelled_id, "state": cancellation["state"], "error": cancellation["error_kind"]}}
        output.write_text(json.dumps(summary | {"requests": measurements}, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(summary, indent=2), flush=True)
    finally:
        for process in reversed(processes):
            close_process(process)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for label in ("fixture", "engine", "model", "candidate", "evidence", "engine-version"):
        parser.add_argument("--" + label, required=True)
    parser.add_argument("--license", default="Apache-2.0")
    parser.add_argument("--quantization", default="Q4_K_M")
    parser.add_argument("--candidate-quantization", default="Q8_0")
    parser.add_argument("--duration", type=int, default=900)
    parser.add_argument("--threads", type=int, default=2)
    options = parser.parse_args()
    check(options.duration >= 1, "duration must be positive")
    run(options)
