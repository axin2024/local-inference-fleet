"""Run a managed batch against an actual local llama.cpp process on an isolated database."""

import argparse
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import urllib.request

from rehearsal import check, wait_until


def run(args):
    fleet = import_module("capacity-rehearsal").Rehearsal(args)
    tenant = "classification-lab"
    try:
        subprocess.run(["go", "build", "-trimpath", "-o", fleet.exe, "./cmd/fleet"], check=True)
        fleet.cli("migrate")
        fleet.env["FLEET_DISPATCH_KEY"] = fleet.cli("secret").decode()
        fleet.admin[tenant] = fleet.credential(tenant, "lab-operator", "admin")
        fleet.service("control", "serve", "-listen", fleet.control, "-registry", fleet.registry)

        def healthy():
            try:
                return fleet.api("", "/api/health")[1]["status"] == "ready"
            except OSError:
                check(fleet.processes["control"].poll() is None, "controller exited")

        wait_until("controller", healthy)
        fleet.node(tenant, "cpu")
        wait_until("node", lambda: any(n["available"] for n in fleet.api(tenant, "/api/nodes")[1]))
        pack = fleet.import_pack(tenant, args.model, "q4_k_m")
        pool = {"pack": pack["digest"], "engine": args.engine_version, "transfer_domain": "local", "nodes": ["cpu"],
                "allow_cpu": True, "min_replicas": 1, "max_replicas": 1, "max_context": 2048,
                "window_ms": 1000, "cooldown_ms": 2000, "tariff": {"revision": 1, "input_micros_per_million": 1000000,
                                                                   "output_micros_per_million": 1000000}}
        fleet.api(tenant, "/api/capacity/pools/chat", pool)
        wait_until("actual engine health probe", lambda: fleet.ready_replicas(tenant) == 1)
        fleet.api(tenant, "/api/capacity/classes/classify", {"enabled": True, "priority": "batch", "max_queue_ms": 5000,
                  "target_ttft_ms": 4000, "input_budget": 8192, "output_budget": 256, "transfer_domain": "local",
                  "applications": ["lab"], "pools": ["chat"]})
        fleet.api(tenant, "/api/applications", {"app": "lab", "owner": "lab-operator", "service_class": "classify",
                                                "models": ["qwen-small"], "requests_per_minute": 30, "monthly_tokens": 10000})
        grant = fleet.api(tenant, "/api/applications/lab/keys", {"lifetime_hours": 1})[1]
        fleet.app[tenant] = grant["token"]

        def admin_method(method, path, body=None):
            data = None if body is None else json.dumps(body).encode()
            req = urllib.request.Request(fleet.origin + path, data=data, method=method, headers={
                "Authorization": "Bearer " + fleet.admin[tenant], "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as response:
                return json.load(response)

        admin_method("PUT", "/api/pools/chat/batch-policy", {"online_reserved": 0, "batch_concurrency": 1, "borrow_idle": False})
        values = ["I love this. Everything was great!", "Terrible! It never worked.", "This is fine."]
        job_input = {"pool": "chat", "pack": pack["digest"], "labels": ["positive", "negative"], "max_output_tokens": 64,
                     "jsonl": "\n".join(json.dumps({"key": str(n), "input": text}) for n, text in enumerate(values))}
        job = fleet.api(tenant, "/v1/batch-jobs", job_input, app=True, headers={"X-Request-ID": "real-engine"})[1]
        base = "/v1/batch-jobs/" + job["id"]
        fleet.api(tenant, base + "/next", {}, app=True)
        paused = fleet.api(tenant, base + "/pause", {}, app=True)[1]
        check(paused["state"] == "paused" and paused["counts"]["succeeded"] == 1, "first engine result missing")
        fleet.api(tenant, base + "/next", {}, app=True, expected=409)
        fleet.api(tenant, base + "/resume", {}, app=True)
        fleet.api(tenant, base + "/next", {}, app=True)
        results = fleet.api(tenant, base + "/results", app=True)[1]
        check(results["counts"]["succeeded"] == 2 and results["counts"]["pending"] == 1, "expected two metered outputs")
        for row in results["results"][:2]:
            check(row["pack"] == pack["digest"] and row["model_version"] == "q4_k_m" and row["label"] in job_input["labels"],
                  "unexpected engine output")
        admin_method("DELETE", "/api/applications/lab/keys/" + grant["id"])
        fleet.api(tenant, base + "/next", {}, app=True, expected=401)
        fleet.api(tenant, base + "/results", app=True, expected=401)
        report = fleet.api(tenant, "/api/applications/lab/traffic/chat")[1]
        check(report["totals"][0]["charged_tokens"] > 0 and report["totals"][0]["requests"] == 2, "settled usage lost")
        budget = fleet.api(tenant, "/api/applications/lab/budget")[1]
        check(budget["settled_tokens"] == report["totals"][0]["charged_tokens"] and budget["reserved_tokens"] == 0,
              "revocation changed completed charges")
        evidence = {k: fleet.report[k] for k in ("platform", "cpu", "logical_cpus", "threads_per_engine", "engine", "mode")}
        evidence.update(job=job["id"], model_sha256=pack["manifest"]["files"][0]["sha256"], results=results["results"],
                        totals=report["totals"], hardware=report["current_hardware"], paused_counts=paused["counts"],
                        revoked_dispatch_http=401, revoked_download_http=401, settled_after_revocation=budget["settled_tokens"])
        Path(args.evidence).write_text(json.dumps(evidence, ensure_ascii=False, indent=2)+"\n", encoding="utf-8")
    finally:
        fleet.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    for field in ["fixture","engine","engine-version","model","evidence"]:
        parser.add_argument("--"+field, required=True)
    parser.add_argument("--device", default="Local CPU")
    parser.add_argument("--threads", type=int, default=min(4, os.cpu_count() or 1))
    parser.set_defaults(repeat=1, warmup=0, duration=0)
    run(parser.parse_args())
