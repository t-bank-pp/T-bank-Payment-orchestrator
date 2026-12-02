"""Run only on a fresh isolated runner. Store records even when SLOs are missed."""

import csv
import io
import json
import os
import platform
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict
from pathlib import Path

out = Path("reports")
out.mkdir(exist_ok=True)
compose = [
    "docker",
    "compose",
    "-p",
    "tbpo47",
    "--profile",
    "demo",
    "--profile",
    "channels",
    "--profile",
    "reconciliation",
    "--profile",
    "callbacks",
    "-f",
    "compose.yaml",
    "-f",
    "qa/stage4/ports.yaml",
]
os.environ["PAYMENT_CHANNELS"] = json.dumps(
    {
        "A": {"fee_minor": 10, "max_amount_minor": 10000},
        "B": {"fee_minor": 20, "max_amount_minor": 20000},
        "C": {"fee_minor": 30},
    }
)
os.environ["DEMO_CALLBACK_SECRET"] = "test-only-stage4-callback-secret-0123456789"
os.environ["EXECUTOR_CALLBACK_SECRETS"] = json.dumps({"C": os.environ["DEMO_CALLBACK_SECRET"]})


def dc(*args):
    return subprocess.check_output([*compose, *args], text=True)


def sql(query, executor=False):
    service, user = ("executor-postgres", "executor") if executor else ("postgres", "payment")
    return dc(
        "exec",
        "-T",
        service,
        "psql",
        "-U",
        user,
        "-d",
        user + "_db",
        "-XAt",
        "-F",
        ",",
        "-c",
        query,
    ).strip()


monitor_stop = threading.Event()


def monitor_resources():
    with (out / "resources.jsonl").open("w") as stream:
        while not monitor_stop.wait(5):
            try:
                sample = subprocess.run(
                    [*compose, "stats", "--no-stream", "--format", "{{json .}}"],
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                record = {"time": time.time(), "data": sample.stdout, "errors": sample.stderr}
            except subprocess.TimeoutExpired:
                record = {"time": time.time(), "data": "", "errors": "docker stats timed out"}
            stream.write(json.dumps(record) + "\n")
            stream.flush()


monitor = threading.Thread(target=monitor_resources, daemon=True)


try:
    # Rebuild on every run: cached project images must not hide changed code.
    dc("build")
    dc("up", "-d", "--wait", "postgres", "executor-postgres", "kafka")
    dc("run", "--rm", "payment", "alembic", "upgrade", "head")
    dc("run", "--rm", "executor", "alembic", "-c", "executor-alembic.ini", "upgrade", "head")
    dc("up", "-d", "--wait", "--scale", "executor-worker=2")
    (out / "stand.txt").write_text(
        platform.platform()
        + "\n"
        + str(os.cpu_count())
        + " CPUs\n"
        + Path("/proc/meminfo").read_text().splitlines()[0]
        + "\n"
        + dc("ps")
    )
    for executor in (False, True):
        sql("CREATE EXTENSION IF NOT EXISTS pg_stat_statements", executor)
        sql("SELECT pg_stat_statements_reset()", executor)
    monitor.start()
    subprocess.run([sys.executable, "qa/stage4/drive.py"], check=True)
    trend = []
    end = time.monotonic() + 530
    while True:
        states = dict(
            csv.reader(io.StringIO(sql("select status,count(*) from payments group by 1")))
        )
        unresolved = int(
            sql("select count(*) from payment_attempts where outcome is null or outcome='unknown'")
        )
        pending_outbox = int(sql("select count(*) from outbox where published_at is null"))
        executor_outbox = int(sql("select count(*) from outbox where published_at is null", True))
        row = dict(
            statuses=states,
            unresolved=unresolved,
            payment_outbox=pending_outbox,
            executor_outbox=executor_outbox,
            time=time.time(),
        )
        trend.append(row)
        (out / "drain.json").write_text(json.dumps(trend))
        print(row, flush=True)
        if not (unresolved or pending_outbox or executor_outbox) or time.monotonic() >= end:
            break
        time.sleep(8)
    payments = list(
        csv.reader(io.StringIO(sql("select id,idempotency_key,status,amount_minor from payments")))
    )
    attempts = list(
        csv.reader(
            io.StringIO(
                sql(
                    "select payment_id,attempt_id,channel_id,coalesce(outcome,'') "
                    "from payment_attempts"
                )
            )
        )
    )
    charges = defaultdict(list)
    for service in ["demo-channel", "demo-channel-b", "demo-channel-c"]:
        query = (
            "select json_extract(request_json,'$.payment_id'),attempt_id,charged_amount_minor "
            "from operations"
        )
        data = json.loads(
            dc(
                "exec",
                "-T",
                service,
                "python",
                "-c",
                "import sqlite3,json,sys; db=sqlite3.connect('/state/channel.sqlite3'); "
                "print(json.dumps(db.execute(sys.argv[1]).fetchall()))",
                query,
            )
        )
        (out / (service + ".json")).write_text(json.dumps(data))
        for pid, aid, amount in data:
            if amount:
                charges[pid].append((aid, amount))
    success = defaultdict(list)
    for pid, aid, _, outcome in attempts:
        if outcome == "succeeded":
            success[pid].append(aid)
    with (out / "requests.csv").open() as f:
        accepted = {r["payment_id"]: r["sequence"] for r in csv.DictReader(f) if not r["error"]}
    ids = {p[0] for p in payments}
    anomalies = []
    for pid, key, status, amount in payments:
        debits = charges[pid]
        if (
            key != "stage4-" + accepted.get(pid, "?")
            or status not in {"succeeded", "failed", "needs_review"}
            or len(debits) > 1
            or len(success[pid]) > 1
            or (
                status == "succeeded"
                and (
                    len(debits) != 1
                    or len(success[pid]) != 1
                    or debits[0] != (success[pid][0], int(amount))
                )
            )
            or (status == "failed" and (debits or success[pid]))
        ):
            anomalies.append(pid)
    (out / "records.json").write_text(json.dumps({"payments": payments, "attempts": attempts}))
    result = dict(
        payments=len(ids),
        unique_acknowledged=len(accepted),
        attempts=len(attempts),
        status_counts=dict(Counter(p[2] for p in payments)),
        debits=sum(map(len, charges.values())),
        duplicate_debits=sum(len(x) > 1 for x in charges.values()),
        double_successes=sum(len(x) > 1 for x in success.values()),
        anomalies=anomalies,
        orphan_payments=list(set(accepted) ^ ids),
        orphan_debits=list(set(charges) - ids),
        drain=trend[-1],
    )
    (out / "invariants.json").write_text(json.dumps(result, indent=2))
    print({k: v for k, v in result.items() if k != "anomalies"}, flush=True)
    stats = json.loads((out / "load.json").read_text())
    complete = (
        len(accepted) == len(ids) == stats["samples"] == 15000
        and not (
            stats["errors"] or anomalies or result["orphan_payments"] or result["orphan_debits"]
        )
        and not (unresolved or pending_outbox or executor_outbox)
    )
    if not complete or stats["p95_ms"] >= 200 or stats["arrival_rps"] < 49.99:
        raise SystemExit("TBPO-47: see load.json, invariants.json and drain.json for unmet targets")
finally:
    monitor_stop.set()
    if monitor.is_alive():
        monitor.join(timeout=20)
    for executor in (False, True):
        try:
            statistics = sql(
                "SELECT coalesce(json_agg(s), '[]'::json) FROM ("
                "SELECT query,calls,total_exec_time,mean_exec_time,max_exec_time,rows,"
                "shared_blks_hit,shared_blks_read,temp_blks_written FROM pg_stat_statements "
                "ORDER BY total_exec_time DESC LIMIT 30) s",
                executor,
            )
            (out / ("executor-sql.json" if executor else "payment-sql.json")).write_text(statistics)
        except subprocess.CalledProcessError:
            pass
    try:
        (out / "services.log").write_text(dc("logs", "--no-color"))
    finally:
        dc("down", "-v")
