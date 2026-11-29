"""Compare fixed and elastic policies with identical arrivals on a disposable local fleet."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import shutil
from statistics import median
import subprocess
import threading
import time
import urllib.error
from urllib.parse import urlencode

from rehearsal import check, close_process, fetch, loopback, wait_until


CLASSES = {
    "interactive": {"queue": 2500, "ttft": 1000, "tokens": 32},
    "batch": {"queue": 7000, "ttft": 3500, "tokens": 88},
    "low": {"queue": 11000, "ttft": 5000, "tokens": 56},
}
TENANTS = ("north", "south")
MODEL = "qwen-small"


class Rehearsal:
    def __init__(self, args):
        self.args = args
        self.root = Path(args.fixture).resolve()
        self.output = Path(args.evidence).resolve()
        self.output.parent.mkdir(parents=True, exist_ok=True)
        self.exe = self.root / ("fleet.exe" if os.name == "nt" else "fleet")
        self.env = dict(os.environ, FLEET_MYSQL_DSN=os.environ["FLEET_TEST_DSN"])
        self.processes = {}
        self.admin = {}
        self.app = {}
        self.packs = {}
        self.origins = {}
        self.control = loopback()
        self.origin = "http://" + self.control
        self.registry = self.root / "registry"
        self.transport_retries = 0
        self.retry_lock = threading.Lock()
        self.report = {"platform": platform.platform(), "cpu": platform.processor(), "logical_cpus": os.cpu_count(),
                       "threads_per_engine": args.threads, "engine": args.engine_version,
                       "repetitions": args.repeat, "warmup_seconds": args.warmup, "sample_seconds": args.duration,
                       "mode": "live-local-engine", "runs": []}

    def cli(self, *args, extra=None):
        result = subprocess.check_output([self.exe, *map(str, args)], env=self.env | (extra or {}), timeout=120)
        return result.strip()

    def service(self, name, *args, extra=None):
        log_path = self.output.with_name(f"{self.output.stem}-{name}.log")
        with log_path.open("ab") as log:
            process = subprocess.Popen([self.exe, *map(str, args)], env=self.env | (extra or {}),
                                       stdout=log, stderr=subprocess.STDOUT,
                                       creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        self.processes[name] = process

    def credential(self, tenant, actor, role):
        return json.loads(self.cli("provision", "-tenant", tenant, "-actor", actor, "-role", role, "-hours", 8))["token"]

    def api(self, tenant, path, body=None, *, app=False, headers=None, expected=200, replay=False):
        token = (self.app if app else self.admin).get(tenant, "")
        for attempt in range(4):
            try:
                with fetch(self.origin, path, token, body, headers) as response:
                    status, value = response.status, json.load(response)
                break
            except urllib.error.HTTPError as error:
                with error:
                    status, value = error.code, json.load(error)
                break
            except (OSError, http.client.HTTPException):
                control = self.processes.get("control")
                if not replay or attempt == 3 or (control and control.poll() is not None):
                    raise
                with self.retry_lock:
                    self.transport_retries += 1
                time.sleep(0.025 * (2 ** attempt))
        if expected is not None:
            check(status == expected, f"{tenant} {path}: HTTP {status}, wanted {expected}: {value}")
        return status, value

    def node(self, tenant, node):
        address = self.origins[tenant, node] = loopback()
        _, result = self.api(tenant, "/api/nodes/" + node, {"endpoint": "http://" + address, "expected_epoch": 0})
        check(result["epoch"] == 1, "unexpected new node epoch")
        key = self.cli("node-key", "-tenant", tenant, "-id", node).decode()
        self.service(f"{tenant}-{node}", "node", "-tenant", tenant, "-id", node, "-listen", address,
                     "-authority", self.origin, "-cache", self.root / f"{tenant}-{node}",
                     "-engine", Path(self.args.engine).resolve(), "-engine-version", self.args.engine_version,
                     "-device", self.args.device, "-threads", self.args.threads, "-ram", 3 << 30,
                     extra={"FLEET_NODE_DISPATCH_KEY": key, "FLEET_NODE_TOKEN": self.credential(tenant, node, "node")})

    def import_pack(self, tenant, source, quantization, model=MODEL):
        directory = self.root / (tenant + "-" + model)
        directory.mkdir()
        target = directory / "model.gguf"
        try:
            os.link(Path(source).resolve(), target)
        except OSError:
            shutil.copyfile(source, target)
        manifest = self.cli("manifest", "-dir", directory, "-model", model, "-version", quantization,
                            "-license", "Apache-2.0", "-quantization", quantization,
                            "-context", 2048, "-ram", 1200 << 20, "-kv-per-token", 65536, "-cpu-allowed",
                            "-probe-prompt", "What is 2 plus 2? Reply with the single digit only.", "-probe-expect", "4")
        (directory / "manifest.json").write_bytes(manifest + b"\n")
        result = json.loads(self.cli("import", "-dir", directory, "-registry", self.registry,
                                    "-accept-license", "Apache-2.0", extra={"FLEET_TOKEN": self.admin[tenant]}))
        return result["pack"]

    def pool(self, tenant, maximum, profile=""):
        _, current = self.api(tenant, "/api/capacity")
        prior = next((p for p in current["pools"] if p["pool"] == "chat"), {})
        config = {"revision": prior.get("revision", 0), "pack": self.packs[tenant]["digest"],
                  "engine": self.args.engine_version, "transfer_domain": "local", "nodes": ["first", "spare"],
                  "allow_cpu": True, "min_replicas": 1, "max_replicas": maximum,
                  "window_ms": 2000, "cooldown_ms": 6000, "max_context": 2048,
                  "tariff": {"revision": 1, "input_micros_per_million": 40000, "output_micros_per_million": 120000}}
        if profile:
            config["profile_id"] = profile
        return self.api(tenant, "/api/capacity/pools/chat", config)[1]

    def setup(self):
        subprocess.run(["go", "build", "-trimpath", "-o", self.exe, "./cmd/fleet"], check=True)
        self.cli("migrate")
        self.env["FLEET_DISPATCH_KEY"] = self.cli("secret").decode()
        for tenant in TENANTS:
            self.admin[tenant] = self.credential(tenant, "ops", "admin")
            self.app[tenant] = self.credential(tenant, "app", "application")
        self.service("control", "serve", "-listen", self.control, "-registry", self.registry)

        def ready():
            try:
                return self.api("", "/api/health")[1]["status"] == "ready"
            except OSError:
                check(self.processes["control"].poll() is None, "control exited before readiness")
                return False

        wait_until("control readiness", ready)
        for tenant in TENANTS:
            self.api(tenant, "/api/limits", {"max_active": 8, "max_queued": 128})
            for node in ("first", "spare"):
                self.node(tenant, node)
            wait_until(f"{tenant} heartbeats", lambda: all(n["available"] for n in self.api(tenant, "/api/nodes")[1]))
            self.packs[tenant] = self.import_pack(tenant, self.args.model if tenant == "north" else self.args.candidate,
                                                  "q4_k_m" if tenant == "north" else "q8_0")
            self.pool(tenant, 1)
            for name, limits in CLASSES.items():
                self.api(tenant, "/api/capacity/classes/" + name, {"service_class_rev": 0, "enabled": True,
                         "priority": name, "max_queue_ms": limits["queue"], "target_ttft_ms": limits["ttft"],
                         "input_budget": 50000, "output_budget": 10000, "transfer_domain": "local",
                         "applications": ["app"], "pools": ["chat"], "fallbacks": []})
        self.report["packs"] = {tenant: {"digest": pack["digest"], "quantization": pack["manifest"]["quantization"],
                                   "file_sha256": pack["manifest"]["files"][0]["sha256"]} for tenant, pack in self.packs.items()}
        group = self.root / "fairness.json"
        group.write_text(json.dumps({"group": "local-cpu", "dispatch_limit_per_second": 10,
                                    "members": [{"tenant": "north", "weight": 60}, {"tenant": "south", "weight": 40}]}))
        self.cli("fair-group", "-file", group)
        for tenant in TENANTS:
            wait_until(f"{tenant} engine probe", lambda: self.ready_replicas(tenant) == 1)

    def ready_replicas(self, tenant):
        return sum(row["state"] == "ready" for row in self.api(tenant, "/api/instances")[1])

    def reservation(self, tenant, identifier):
        return self.api(tenant, "/inference/reservations/" + identifier, app=True, replay=True)[1]

    def run_request(self, case, key):
        tenant, cls = case["tenant"], case["class"]
        start = time.monotonic()
        result = {"case": case["id"], "tenant": tenant, "class": cls, "ttft_ms": None,
                  "decode_tokens_per_second": None, "generated": None, "prompt": None, "charge_micros": None}
        deadline = datetime.now(timezone.utc) + timedelta(seconds=25)
        reservation = {"service_class": cls, "model": case.get("model", MODEL),
                       "max_output_tokens": case.get("max_tokens", CLASSES[cls]["tokens"]), "input_tokens": 1024,
                       "deadline": deadline.isoformat(), "allowed_fallbacks": case.get("fallbacks", []),
                       "task": case.get("task", "")}
        if case.get("retry_of"):
            reservation["retry_of"] = case["retry_of"]
        status, reserved = self.api(tenant, "/inference/reservations", reservation, app=True,
                                    headers={"Idempotency-Key": key}, expected=None, replay=True)
        result["http"] = status
        if status not in (200, 202):
            result.update(state="rejected" if status == 429 else "error", reason=reserved.get("queue_reason", str(reserved.get("error"))),
                          reservation=reserved.get("reservation_id"))
            return result
        rid = result["reservation"] = reserved["reservation_id"]
        path = "/inference/reservations/" + rid
        if case["action"] == "cancel-before-chat":
            self.api(tenant, path + "/cancel", {}, app=True, replay=True)
        else:
            self.chat(case, result, rid, start)

        def terminal():
            current = self.reservation(tenant, rid)
            if current["state"] == "reserved" and ("network_error" in result or result["http"] >= 400):
                status, _ = self.api(tenant, path + "/cancel", {}, app=True, expected=None, replay=True)
                check(status in (200, 409), f"failed to release abandoned reservation {rid}: HTTP {status}")
            return current if current["state"] not in ("reserved", "queued", "running") else None

        details = wait_until(f"terminal reservation {rid}", terminal, timeout=33)
        result.update(reservation_state=details["state"], reason=details["queue_reason"], request=details.get("request_id"))
        if details.get("usage"):
            usage = details["usage"]
            result.update(prompt=usage["prompt_tokens"], generated=usage["generated_tokens"],
                          charge_micros=usage["charge_micros"], usage_source=usage.get("usage_source"))
        if details.get("request_id"):
            _, request = self.api(tenant, "/api/requests/" + details["request_id"], app=True, replay=True)
            result.update(state=request["state"], failure=request.get("error_kind"), node=request.get("node"),
                          model_version=request.get("attempt", {}).get("model_version"), queue_ms=request["queue_ms"])
        else:
            result["state"] = details["state"]
        result["duration_ms"] = round((time.monotonic() - start) * 1000, 2)
        return result

    def chat(self, case, result, rid, start):
        path = "/v1/chat/completions"
        body = {"model": case.get("model", MODEL), "messages": [{"role": "user", "content": case["prompt"]}], "temperature": 0,
                "max_tokens": case.get("max_tokens", CLASSES[case["class"]]["tokens"]), "stream": True}
        headers = {"X-Fleet-Reservation": rid}
        try:
            with fetch(self.origin, path, self.app[case["tenant"]], body, headers) as response:
                result["http"] = response.status
                result["executed_pack"] = response.headers.get("X-Fleet-Pack")
                result["fallback"] = response.headers.get("X-Fleet-Evaluation")
                for raw in response:
                    if not raw.startswith(b"data:"):
                        continue
                    content = raw[5:].strip()
                    if content == b"[DONE]":
                        result["done"] = True
                        break
                    event = json.loads(content)
                    terms = event.get("choices") or []
                    delta = terms[0].get("delta", {}) if terms else {}
                    if case.get("capture") and delta.get("content"):
                        result["text"] = result.get("text", "") + delta["content"]
                    if result["ttft_ms"] is None and (delta.get("content") or delta.get("reasoning_content")):
                        result["ttft_ms"] = round((time.monotonic() - start) * 1000, 2)
                    timing = event.get("timings") or {}
                    if timing.get("predicted_per_second"):
                        result["decode_tokens_per_second"] = round(timing["predicted_per_second"], 4)
                    if timing.get("prompt_per_second"):
                        result["prefill_tokens_per_second"] = round(timing["prompt_per_second"], 4)
                    if case["action"] == "cancel-at-20" and timing.get("predicted_n") == 20:
                        result["cancel_observed_tokens"] = 20
                        return
        except urllib.error.HTTPError as error:
            with error:
                result["http"] = error.code
                result["http_error"] = json.load(error).get("error")
        except (OSError, http.client.HTTPException) as error:
            result["network_error"] = type(error).__name__

    def profiles(self):
        profiles = {}
        workloads = (
            ("short", "List the numbers from 1 to 250 separated only by commas. Continue without explanation.", 16),
            ("long", "Give the ordered list only, separated by commas. " * 16 +
             "Now list the integers from 1 through 250.", 64),
        )
        for tenant in TENANTS:
            _, overview = self.api(tenant, "/api/capacity")
            cold = next(a["warmup_ms"] for a in overview["actions"] if a["action"] == "expand" and a["warmup_ms"] is not None)
            for length, prompt, max_tokens in workloads:
                case = {"id": f"profile-{tenant}-{length}", "tenant": tenant, "class": "batch",
                        "action": "complete", "prompt": prompt, "max_tokens": max_tokens}
                samples = [self.run_request(case, f"profile-{length}-{n}") for n in range(4)]
                check(all(r["state"] == "completed" and r.get("ttft_ms") and r.get("prefill_tokens_per_second") and
                          r.get("decode_tokens_per_second") and r["prompt"] and r["generated"] for r in samples),
                      f"missing timing or token samples for {tenant}/{length}: {samples}")
                actual_lengths = {(sample["prompt"], sample["generated"]) for sample in samples}
                check(len(actual_lengths) == 1, f"{tenant}/{length} crossed token length groups: {actual_lengths}")
                prompt_tokens, output_tokens = next(iter(actual_lengths))
                profile = {"pack": self.packs[tenant]["digest"], "engine": self.args.engine_version, "device": self.args.device,
                           "source": "measured", "slots": 1, "samples": len(samples), "fixture_digest": digest(case),
                           "cold_ms": max(1, cold), "warm_ms": max(1, round(median(r["ttft_ms"] for r in samples))),
                           "prefill_tokens_per_second": median(r["prefill_tokens_per_second"] for r in samples),
                           "decode_tokens_per_second": median(r["decode_tokens_per_second"] for r in samples),
                           "measured_at": datetime.now(timezone.utc).isoformat(),
                           "workload": {"node_type": "cpu", "prompt_tokens": prompt_tokens, "generated_tokens": output_tokens}}
                receipt = self.api(tenant, "/api/capacity/profiles", profile)[1]
                self.report.setdefault("workload_profiles", {}).setdefault(tenant, {})[length] = receipt
                self.report.setdefault("profile_samples", {}).setdefault(tenant, {})[length] = samples
                if length == "short":
                    profiles[tenant] = receipt
        self.report["profiles"] = profiles
        return profiles

    def apply_workload(self, plan, key, fault=None):
        start = time.monotonic()
        pending = []
        with ThreadPoolExecutor(max_workers=24) as workers:
            outage = workers.submit(self.take_node_offline, start, *fault) if fault else None
            for case in plan:
                delay = start + case["offset_ms"] / 1000 - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                pending.append(workers.submit(self.run_request, case, f"{key}-{case['id']}"))
        return [future.result() for future in pending], outage.result() if outage else None

    def take_node_offline(self, start, tenant, node):
        time.sleep(max(0, start + self.args.outage_at - time.monotonic()))
        before = self.api(tenant, "/api/instances", replay=True)[1]
        process = self.processes[f"{tenant}-{node}"]
        check(process.poll() is None, "fault node already stopped")
        close_process(process)
        _, retirement = self.api(tenant, f"/api/nodes/{node}/retire", {"epoch": 1})
        nodes = self.api(tenant, "/api/nodes", replay=True)[1]
        offline = next(item for item in nodes if item["id"] == node)
        check(not offline["available"] and process.poll() is not None, "fault node is still accepting work")
        return {"tenant": tenant, "node": node, "offset_ms": round((time.monotonic() - start) * 1000),
                "agent_exit_code": process.returncode, "retirement": retirement, "node_snapshot": offline,
                "instances_before_outage": before}

    def save(self):
        self.report["safe_transport_retries"] = self.transport_retries
        temporary = self.output.with_suffix(".partial")
        temporary.write_text(json.dumps(self.report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(temporary, self.output)

    def experiment(self):
        self.setup()
        if self.args.quality:
            self.quality()
            return
        profiles = self.profiles()
        case = {"id": "cancel-after-20", "tenant": "north", "class": "batch", "action": "cancel-at-20",
                "prompt": "List the numbers from 1 to 250 separated only by commas. Continue without explanation."}
        self.report["cancel_after_20"] = self.run_request(case, "exact-cancel-a11")
        check(self.report["cancel_after_20"]["state"] == "partial" and self.report["cancel_after_20"]["generated"] == 20,
              f"incorrect partial token settlement: {self.report['cancel_after_20']}")
        if self.args.verify_workbench:
            self.verify_usage_ledger(case, self.report["cancel_after_20"])
            self.save()
            subprocess.run(["node", "scripts/profile-browser.cjs", str(self.output)], check=True, timeout=70,
                           env=os.environ | {"FLEET_BROWSER_ORIGIN": self.origin, "FLEET_BROWSER_ADMIN": self.admin["north"]})
            return
        self.report["workload"] = workload(self.args.duration)
        self.report["workload_sha256"] = digest(self.report["workload"])
        self.report["configured_outage_s"] = self.args.outage_at
        warmup = workload(self.args.warmup)
        self.save()
        for policy, maximum in (("fixed", 1), ("elastic", 2)):
            if self.args.policy and self.args.policy != policy:
                continue
            for tenant in TENANTS:
                self.pool(tenant, maximum, profiles[tenant]["profile_id"])
            for trial in range(1, self.args.repeat + 1):
                key = f"{policy}-{trial}"
                print(f"{key}: warming for {self.args.warmup}s", flush=True)
                for tenant in TENANTS:
                    wait_until(f"{tenant} baseline ready count", lambda: self.ready_replicas(tenant) == 1)
                if warmup:
                    self.apply_workload(warmup, key + "-warm")
                print(f"{key}: sampling {len(self.report['workload'])} requests for {self.args.duration}s", flush=True)
                actions = {t: self.api(t, "/api/capacity")[1]["actions"] for t in TENANTS}
                started = datetime.now(timezone.utc)
                rows, outage = self.apply_workload(self.report["workload"], key + "-sample",
                                                    ("north", "first") if self.args.outage_at else None)
                finished = datetime.now(timezone.utc)
                views = {t: self.api(t, "/api/capacity")[1] for t in TENANTS}
                usage = {t: self.api(t, "/api/metrics")[1]["hardware"][:5] for t in TENANTS}
                query = urlencode({"pool": "chat", "from": started.isoformat(), "until": finished.isoformat()})
                windows = {t: self.api(t, "/api/capacity/windows?" + query, replay=True)[1] for t in TENANTS}
                in_flight = sum(view["outstanding_reservations"] for view in views.values())
                check(in_flight == 0, f"{key}: found unreleased reservations")
                max_seen = max([w["ready_replicas"] + w["warming_replicas"] for history in windows.values() for w in history] or [0])
                max_ready = max([w["ready_replicas"] for history in windows.values() for w in history] or [0])
                check(max_seen <= maximum, f"{key}: replica maximum violated")
                data = {"policy": policy, "trial": trial, "replica_limit_per_tenant": maximum,
                        "started_at": started.isoformat(), "finished_at": finished.isoformat(),
                        "peak_warming_and_ready": max_seen, "peak_ready_replicas": max_ready, "outstanding": in_flight,
                        "summary": summarize(rows, self.args.duration), "records": rows,
                        "outage": outage,
                        "instances_after_sample": {t: self.api(t, "/api/instances", replay=True)[1] for t in TENANTS},
                        "device_samples": usage, "scaling_windows": windows,
                        "scaling_actions": {t: [a for a in views[t]["actions"] if a["scaling_id"] not in
                                                 {v["scaling_id"] for v in actions[t]}] for t in TENANTS}}
                self.report["runs"].append(data)
                self.save()
                print(f"{key}: {json.dumps(data['summary'])}", flush=True)

    def verify_usage_ledger(self, case, partial):
        retry = self.run_request(case | {"id": "retry-after-20", "action": "complete", "retry_of": partial["reservation"]}, "retry-a11")
        cancelled = self.run_request(case | {"id": "cancel-before-dispatch", "action": "cancel-before-chat"}, "cancel-a11")
        now = datetime.now(timezone.utc)
        params = {"from": (now - timedelta(minutes=5)).isoformat(), "until": now.isoformat(), "pool": "chat"}
        path = "/api/capacity/usage?" + urlencode(params)
        _, response = self.api("north", path)
        rows = {entry["reservation_id"]: entry for entry in response["entries"]}
        self.api("north", path, app=True, expected=403)
        for result in (partial, retry, cancelled):
            entry = rows[result["reservation"]]
            identity = result.get("request") or result["reservation"]
            _, exact = self.api("north", path + "&" + urlencode({"object": identity}))
            check(exact["entries"] == [entry], f"ledger lookup did not preserve request identity: {identity}")
            check(entry["pool"] == "chat" and entry.get("request_id") == result.get("request"), "wrong request or pool in ledger")
        initial_entry, retry_entry, cancelled_entry = (rows[result["reservation"]] for result in (partial, retry, cancelled))
        check(initial_entry["request_state"] == "partial" and retry_entry["request_state"] == "completed" and
              retry_entry["retry_of"] == initial_entry["reservation_id"], "the retry did not retain the original attempt")
        for result, entry in ((partial, initial_entry), (retry, retry_entry)):
            check(entry["actual_pool"] == "chat" and entry["usage_id"] == result["reservation"] and
                  entry["settled_tokens"] == result["prompt"] + result["generated"] and
                  entry["usage"]["charge_micros"] == result["charge_micros"] and
                  entry["usage"]["usage_source"] == result["usage_source"], f"ledger did not reconcile the measured settlement: {entry}")
        check(cancelled_entry["reservation_state"] == "cancelled" and cancelled_entry["settled_tokens"] is None and
              "usage_id" not in cancelled_entry and "usage" not in cancelled_entry, "an unexecuted cancellation acquired a charge")
        self.report["usage_ledger"] = {"partial": initial_entry, "retry": retry_entry, "cancelled": cancelled_entry}

    def quality(self):
        tenant, alternate, task = "north", "qwen-small-q8", "single-digit-arithmetic"
        pack = self.import_pack(tenant, self.args.candidate, "q8_0", alternate)
        view = self.api(tenant, "/api/capacity")[1]
        primary = next(p for p in view["pools"] if p["pool"] == "chat")
        keys = ("pack", "engine", "transfer_domain", "nodes", "allow_cpu", "min_replicas", "max_replicas",
                "window_ms", "cooldown_ms", "max_context", "tariff", "revision")
        config = {key: primary[key] for key in keys}
        self.api(tenant, "/api/capacity/pools/chat", config | {"nodes": ["first"]})
        self.api(tenant, "/api/capacity/pools/quality", config | {"revision": 0, "nodes": ["spare"], "pack": pack["digest"],
                 "tariff": {"revision": 1, "input_micros_per_million": 80000, "output_micros_per_million": 180000}})
        wait_until("alternate pack probe", lambda: any(i["state"] == "ready" and i["node"] == "spare"
                   for i in self.api(tenant, "/api/instances")[1]))
        cls = {"service_class_rev": 1, "enabled": True, "priority": "interactive", "max_queue_ms": 1800,
               "target_ttft_ms": 1000, "input_budget": 50000, "output_budget": 10000, "transfer_domain": "local",
               "applications": ["app", "other-app"], "pools": ["chat", "quality"], "fallbacks": []}
        self.api(tenant, "/api/capacity/classes/interactive", cls)
        tasks = [(1, 2), (3, 2), (1, 7), (4, 2), (3, 3), (2, 2), (3, 0), (1, 5), (1, 0), (4, 3), (2, 6), (4, 5)]
        samples = []
        for n, (a, b) in enumerate(tasks):
            prompt = f"What is {a} plus {b}? Reply with the single digit only."
            case = {"id": n + 1, "tenant": tenant, "class": "interactive", "action": "complete", "prompt": prompt,
                    "capture": True, "task": task}
            row = {"prompt": prompt, "expected": str(a + b), "outputs": {}}
            for model in (MODEL, alternate):
                result = self.run_request(case | {"model": model}, f"quality-{n}-{model}")
                result["correct"] = result.get("text", "").strip() == row["expected"]
                row["outputs"][model] = result
            samples.append(row)
        scores = {model: sum(row["outputs"][model]["correct"] for row in samples) * 10000 // len(samples)
                  for model in (MODEL, alternate)}
        self.report.update(substitution_samples=samples, substitution_scores_bps=scores, substitution_minimum_bps=7500)
        self.save()
        pairs = [{"primary_reservation": row["outputs"][MODEL]["reservation"],
                  "alternate_reservation": row["outputs"][alternate]["reservation"]} for row in samples]
        terms = {"primary_pack": primary["pack"], "alternate_pack": pack["digest"], "task": task, "transfer_domain": "local",
                 "report_sha256": digest(samples), "samples": len(samples), "primary_score_bps": scores[MODEL],
                 "alternate_score_bps": scores[alternate], "minimum_score_bps": 7500, "applications": ["app"]}
        crossed = [pair | {"alternate_reservation": pairs[(n + 1) % len(pairs)]["alternate_reservation"]} for n, pair in enumerate(pairs)]
        bad_status, _ = self.api(tenant, "/api/capacity/evaluations", terms | {"comparison": {"pairs": crossed}}, expected=422)
        approval = self.api(tenant, "/api/capacity/evaluations", terms | {"comparison": {"pairs": pairs}})[1]
        expected = [sum(row["outputs"][model]["charge_micros"] for row in samples) for model in (MODEL, alternate)]
        check([approval["comparison"][side]["charge_micros"] for side in ("primary", "alternate")] == expected and
              approval["approved_models"] == [alternate], "database comparison did not return the measured costs and approved model")
        self.api(tenant, "/api/capacity/classes/interactive", cls | {"service_class_rev": 2, "fallbacks": [approval["evaluation_id"]]})
        saved = next(e for e in self.api(tenant, "/api/capacity")[1]["evaluations"] if e["evaluation_id"] == approval["evaluation_id"])
        check(saved == approval, "evaluation readback differs from the approval receipt")
        case = {"id": "switch", "tenant": tenant, "class": "interactive", "action": "complete", "capture": True,
                "prompt": "What is 2 plus 2? Reply with the single digit only.", "task": task}
        original_app = self.app[tenant]
        self.app[tenant] = self.credential(tenant, "other-app", "application")
        try:
            unauthorized = self.run_request(case | {"fallbacks": [alternate]}, "switch-wrong-application")
            check(unauthorized["http"] == 422, "an application outside the evaluation scope could reserve the alternative")
        finally:
            self.app[tenant] = original_app
        self.report.update(substitution_approval=approval, mismatched_task_pair_http=bad_status, unauthorized_application=unauthorized)
        self.save()
        if os.getenv("FLEET_EVAL_BROWSER") == "1":
            subprocess.run(["node", "scripts/evaluation-browser.cjs", str(self.output)], check=True, timeout=70,
                           env=os.environ | {"FLEET_BROWSER_ORIGIN": self.origin, "FLEET_BROWSER_ADMIN": self.admin[tenant]})
        process = self.processes[f"{tenant}-first"]
        close_process(process)
        self.api(tenant, "/api/nodes/first/retire", {"epoch": 1})
        refused = self.run_request(case, "switch-denied")
        fallback = self.run_request(case | {"fallbacks": [alternate]}, "switch-allowed")
        self.report.update(no_fallback=refused, allowed_fallback=fallback)
        self.save()
        check(refused["http"] == 429 and refused["reservation_state"] == "rejected" and
              fallback.get("fallback") == approval["evaluation_id"] and
              fallback.get("executed_pack") == pack["digest"] and fallback["state"] == "completed", "live model fallback did not validate")
        print(f"Quality evaluation verified, primary and alternate scores {scores}", flush=True)

    def close(self):
        for p in reversed(list(self.processes.values())):
            close_process(p)


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def workload(seconds):
    result = []
    offset = 0
    while offset < seconds * 1000:
        index = len(result)
        tenant = TENANTS[0] if index % 5 < 3 else TENANTS[1]
        cls = tuple(CLASSES)[index % len(CLASSES)]
        phrase = "The following list must contain many numbers, and must avoid commentary. "
        prompt = phrase * (1 if cls == "interactive" else 9) + f"List every integer from {(index % 7)+1} to 250, separated by commas."
        action = "cancel-before-chat" if index % 23 == 22 else "cancel-at-20" if index % 31 == 30 else "complete"
        result.append({"id": index + 1, "offset_ms": offset, "tenant": tenant, "class": cls, "prompt": prompt, "action": action})
        offset += 170 if offset % 30000 < 8000 else 510
    return result


def summarize(rows, seconds):
    ttft = sorted(r["ttft_ms"] for r in rows if r["state"] == "completed" and r["ttft_ms"] is not None)
    completed = sum(r["state"] == "completed" for r in rows)
    rejected = sum(r["state"] == "rejected" or r.get("http") == 429 for r in rows)
    failed = sum((r["state"] in ("failed", "error") or "network_error" in r) and r.get("http") != 429 for r in rows)
    cancelled = sum(r["state"] == "cancelled" or r["state"] == "partial" and r.get("cancel_observed_tokens") == 20 for r in rows)
    partial = sum(r["state"] == "partial" and r.get("cancel_observed_tokens") != 20 for r in rows)
    return {"submitted": len(rows), "completed": completed, "rejected": rejected, "failed": failed, "cancelled": cancelled,
            "interrupted_partial": partial,
            "timeouts": sum((r.get("failure") or "").endswith("timeout") for r in rows),
            "completed_per_second": round(completed / seconds, 4), "rejection_rate": round(rejected / len(rows), 5),
            "cancellation_rate": round(cancelled / len(rows), 5),
            "ttft_p95_ms": ttft[math.ceil(len(ttft) * .95) - 1] if ttft else None,
            "fallbacks": sum(bool(r.get("fallback")) for r in rows), "total_generated": sum(r["generated"] or 0 for r in rows)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("fixture", "model", "candidate", "engine", "engine-version", "evidence"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--device", default="Local CPU")
    parser.add_argument("--threads", type=int, default=3)
    parser.add_argument("--duration", type=int, default=900)
    parser.add_argument("--warmup", type=int, default=180)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--policy", choices=["fixed", "elastic"])
    parser.add_argument("--outage-at", type=int, default=0)
    parser.add_argument("--quality", action="store_true")
    parser.add_argument("--verify-workbench", action="store_true")
    args = parser.parse_args()
    if args.duration < 1 or args.warmup < 0 or args.repeat < 1:
        parser.error("positive sample duration and repetitions are required")
    if args.outage_at and not (0 < args.outage_at < args.duration and args.policy and args.repeat == 1):
        parser.error("schedule one outage inside a single-policy, single-repetition run")
    experiment = Rehearsal(args)
    try:
        experiment.experiment()
    finally:
        experiment.close()


if __name__ == "__main__":
    main()
