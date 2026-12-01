"""Process a submitted job until it completes, pauses, or its application key is revoked."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import threading
import urllib.error
import urllib.request


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def run(origin, job, token, workers):
    base = origin.rstrip("/") + "/v1/batch-jobs/" + job
    stop = threading.Event()

    def request(path, method):
        req = urllib.request.Request(base + path, method=method, headers={"Authorization": "Bearer " + token})
        with urllib.request.build_opener(NoRedirect).open(req, timeout=45) as response:
            return json.load(response)

    def process():
        try:
            while not stop.is_set():
                status = request("", "GET")
                if status["state"] != "queued":
                    stop.set()
                    return
                try:
                    status = request("/next", "POST")
                except urllib.error.HTTPError as error:
                    with error:
                        if error.code not in (409, 429):
                            raise
                    stop.wait(1)
                    continue
                print(json.dumps(status, ensure_ascii=False), flush=True)
                if status["state"] != "queued":
                    stop.set()
        finally:
            stop.set()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        tasks = [pool.submit(process) for _ in range(workers)]
        try:
            for task in tasks:
                task.result()
        finally:
            stop.set()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("origin")
    parser.add_argument("job")
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()
    token = os.getenv("FLEET_APPLICATION_KEY")
    if not token or not re.fullmatch("[a-f0-9]{32}", args.job) or not 1 <= args.workers <= 64:
        parser.error("set FLEET_APPLICATION_KEY and supply a valid job ID and 1–64 workers")
    run(args.origin, args.job, token, args.workers)
