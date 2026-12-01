"""An open arrival schedule keeps slow responses from reducing the offered load."""

import csv
import json
import math
import time
from pathlib import Path

import gevent
from locust.env import Environment
from locustfile import Shopper

env = Environment(user_classes=[Shopper])
runner = env.create_local_runner()
out = Path("reports")
rows = []
observations = {}


def record(context, response_time, exception, **kwargs):
    observations[context["sequence"]] = (response_time, str(exception or ""))


env.events.request.add_listener(record)


def send(seq):
    user = Shopper(env)
    user.sequence = seq
    user.payment_id = None
    t = time.monotonic() - start
    try:
        user.checkout()
        duration, error = observations.pop(seq)
    except Exception as exc:
        duration, error = (time.monotonic() - start - t) * 1000, str(exc)
    rows.append((seq, t, duration, user.payment_id or "", error))


start = time.monotonic()
jobs = []
for seq in range(15000):
    gevent.sleep(max(0, start + seq / 50 - time.monotonic()))
    jobs.append(gevent.spawn(send, seq))
gevent.joinall(jobs, raise_error=True)
elapsed = time.monotonic() - start
runner.quit()
with (out / "requests.csv").open("w") as f:
    writer = csv.writer(f)
    writer.writerow(["sequence", "started_s", "latency_ms", "payment_id", "error"])
    writer.writerows(sorted(rows))
latencies = sorted(r[2] for r in rows)
stats = {
    "samples": len(rows),
    "starts_within_300s": sum(r[1] < 300 for r in rows),
    "arrival_rps": sum(r[1] < 300 for r in rows) / 300,
    "elapsed_with_responses_s": elapsed,
    "completed_rps": len(rows) / elapsed,
    "errors": sum(bool(r[4]) for r in rows),
    "p95_ms": latencies[math.ceil(0.95 * len(latencies)) - 1],
}
(out / "load.json").write_text(json.dumps(stats, indent=2))
print(stats, flush=True)
