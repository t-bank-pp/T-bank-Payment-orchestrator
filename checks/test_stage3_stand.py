"""TBPO-42. Run explicitly on a disposable Linux Docker host with idle demo ports."""

import json
import os
import subprocess
import time
from pathlib import Path
from uuid import uuid4

import httpx

REPORT = Path("reports/stage3-stand.json")
COMPOSE = [
    "docker",
    "compose",
    "-p",
    "tbpo42",
    "--profile",
    "demo",
    "--profile",
    "channels",
    "--profile",
    "reconciliation",
    "-f",
    "compose.yaml",
    "-f",
    "checks/stage3-ports.yaml",
]
API = "http://127.0.0.1:8000/payments"


def cmd(*args):
    return subprocess.check_output(args, text=True, timeout=300).strip()


def dc(*args):
    return cmd(*COMPOSE, *args)


def wait(read, accept, seconds=100):
    end = time.monotonic() + seconds
    while True:
        value = read()
        if accept(value):
            return value
        if time.monotonic() >= end:
            raise AssertionError(f"Deadline. Last observation: {value}")
        time.sleep(0.3)


def create(recipient):
    r = httpx.post(
        API,
        headers={"Idempotency-Key": uuid4().hex},
        json={"amount_minor": 125000, "currency": "RUB", "recipient": recipient},
    )
    r.raise_for_status()
    return r.json()["payment_id"]


def observe(pid, predicate):
    return wait(lambda: httpx.get(f"{API}/{pid}").raise_for_status().json(), predicate)


def ledger(service, pid):
    sql = """select attempt_id, charged_amount_minor from operations
             where json_extract(request_json, '$.payment_id')=?"""
    script = (
        "import json,sqlite3,sys; print(json.dumps(sqlite3.connect('/state/channel.sqlite3')"
        ".execute(sys.argv[1],(sys.argv[2],)).fetchall()))"
    )
    return json.loads(dc("exec", "-T", service, "python", "-c", script, sql, pid))


def outbox(pid):
    return dc(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "payment",
        "-d",
        "payment_db",
        "-Atc",
        f"SELECT count(*) FROM outbox WHERE message_key='{pid}' AND published_at IS NULL",
    )


def test_stage3_stand():
    # Project name belongs exclusively to this run on a disposable host.
    evidence = {"payments": {}}
    REPORT.parent.mkdir(exist_ok=True)

    def save():
        REPORT.write_text(json.dumps(evidence, indent=2, ensure_ascii=False))

    def finish(pid, status, charges, route=("A",)):
        state = observe(pid, lambda p: p["status"] == status)
        ledgers = {s: ledger(s, pid) for s in ["demo-channel", "demo-channel-b", "demo-channel-c"]}
        evidence["payments"][pid] = {"get": state, "ledgers": ledgers}
        save()
        values = [v for rows in ledgers.values() for _, v in rows if v]
        assert values == charges
        assert [attempt["channel_id"] for attempt in state["attempts"]] == list(route)

    try:
        dc("up", "-d", "--wait", "postgres", "executor-postgres", "kafka")
        dc("run", "--rm", "payment", "alembic", "upgrade", "head")
        dc("run", "--rm", "executor", "alembic", "-c", "executor-alembic.ini", "upgrade", "head")
        dc("up", "-d", "--wait", "--scale", "executor-consumer=2")
        finish(create("demo-decline"), "failed", [])
        # Hold automatic reconciliation long enough to capture the intermediate API state.
        dc("stop", "executor-reconciliation")
        pid = create("demo-timeout")
        evidence["timeout_before_reconciliation"] = observe(
            pid, lambda p: any(a["outcome"] == "unknown" for a in p["attempts"])
        )
        save()
        dc("start", "executor-reconciliation")
        finish(pid, "succeeded", [125000])

        pid = create("demo-timeout")
        wait(lambda: ledger("demo-channel", pid), bool, 30)
        worker = dc("ps", "-q", "executor-worker")
        consumer = dc("ps", "-q", "executor-consumer").splitlines()[0]
        # Capture the worker while it is still waiting for the channel response.
        cmd("docker", "pause", worker)
        evidence["crash_before"] = httpx.get(f"{API}/{pid}").raise_for_status().json()
        assert evidence["crash_before"]["attempts"][0]["outcome"] is None
        cmd("docker", "update", "--restart=no", worker, consumer)
        cmd("docker", "kill", consumer)
        dc("run", "-d", "--no-deps", "executor-worker")
        cmd("docker", "unpause", worker)
        cmd("docker", "kill", worker)
        finish(pid, "succeeded", [125000])
        group = dc(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "kafka:9092",
            "--group",
            "executor-attempts-v1",
            "--describe",
            "--members",
            "--verbose",
        )
        evidence["surviving_consumer_group"] = group
        save()
        assert "attempt.commands" in group and "0,1,2" in group.replace(" ", "")

        dc("stop", "kafka")
        start = time.monotonic()
        pid = create("demo-success")
        assert outbox(pid) == "1"
        time.sleep(max(0, 60 - (time.monotonic() - start)))
        evidence["kafka_outage"] = {
            "seconds_stopped": time.monotonic() - start,
            "payment_id": pid,
            "unpublished_before_restart": outbox(pid),
        }
        save()
        assert evidence["kafka_outage"]["unpublished_before_restart"] == "1"
        dc("start", "kafka")
        finish(pid, "succeeded", [125000])
        assert outbox(pid) == "0"

        # Inject a real connection refusal only on A. B and C keep their normal endpoints.
        for replica in cmd(
            "docker",
            "ps",
            "-q",
            "--filter",
            "label=com.docker.compose.project=tbpo42",
            "--filter",
            "label=com.docker.compose.service=executor-worker",
        ).splitlines():
            cmd("docker", "stop", replica)
        os.environ["STAGE3_CHANNEL_A"] = "http://demo-channel:18089"
        dc("up", "-d", "--no-deps", "executor-worker")
        series = []
        for number in range(6):
            pid = create("demo-success")
            finish(pid, "succeeded", [125000], ("A", "B") if number < 5 else ("B",))
            series.append(pid)
        evidence["five_declines_and_next_payment"] = series
        save()
    finally:
        save()
        subprocess.run(
            [*COMPOSE, "logs", "--no-color", "--tail=150"],
            stdout=Path("reports/stage3-compose.log").open("w"),
            check=False,
        )
        dc("down", "-v")
