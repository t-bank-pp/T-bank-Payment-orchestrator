"""Run the TBPO-50 walkthrough against a fresh, isolated Compose project."""

import json
import os
import shlex
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def post_payment(base, key):
    data = {"amount_minor": 125000, "currency": "RUB", "recipient": "demo-success"}
    request = Request(
        f"{base}/payments",
        data=json.dumps(data).encode(),
        headers={"Content-Type": "application/json", "Idempotency-Key": key},
    )
    with urlopen(request, timeout=10) as response:
        require(response.status == 202, f"POST: HTTP {response.status}")
        return json.load(response)["payment_id"]


def completed_payment(base, payment_id):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        with urlopen(f"{base}/payments/{payment_id}", timeout=5) as response:
            payment = json.load(response)
        if payment["status"] == "succeeded":
            return payment
        require(payment["status"] not in {"failed", "needs_review"}, f"{payment_id}: {payment}")
        time.sleep(0.5)
    raise TimeoutError(f"{payment_id}: истекло время ожидания succeeded")


def main():
    project = f"tbpo50-{uuid4().hex[:12]}"
    compose = [
        "docker",
        "compose",
        "-p",
        project,
        "-f",
        "compose.yaml",
        "-f",
        "compose.showcase.yaml",
        "--profile",
        "demo",
        "--profile",
        "channels",
    ]
    env = {
        **os.environ,
        "PAYMENT_FIXED_CHANNEL_ID": "",
        "PAYMENT_CHANNELS": "null",
        "PAYMENT_ROUTING_STRATEGY": "cheapest",
        "TBPO_DEMO_ACCEPT_A": "true",
    }

    def run(*args, capture=False):
        result = subprocess.run(
            [*compose, *args],
            cwd=ROOT,
            env=env,
            check=True,
            stdout=subprocess.PIPE if capture else None,
            text=True,
            encoding="utf-8",
        )
        return result.stdout.strip() if capture else None

    print(f"Стенд: {project}", flush=True)
    print(
        "Остановить и удалить данные этого показа из корня проекта:\n"
        + shlex.join([*compose, "down", "-v"]),
        flush=True,
    )
    run("build", "payment", "executor")
    run("up", "-d", "--wait", "postgres", "executor-postgres", "kafka")
    run("run", "--rm", "--no-deps", "payment", "alembic", "upgrade", "head")
    run(
        "run",
        "--rm",
        "--no-deps",
        "executor",
        "alembic",
        "-c",
        "executor-alembic.ini",
        "upgrade",
        "head",
    )
    run(
        "up",
        "-d",
        "--wait",
        "--no-build",
        "payment",
        "demo-channel",
        "demo-channel-b",
        "executor-worker",
        "executor-consumer",
        "executor-publisher",
        "payment-worker",
        "payment-consumer",
    )
    base = "http://" + run("port", "payment", "8000", capture=True)
    first = post_payment(base, "showcase-original")
    print(f"1. POST {first}: ожидаем успех через A.", flush=True)
    require(post_payment(base, "showcase-original") == first, "Повтор POST изменил payment_id")
    attempts = completed_payment(base, first)["attempts"]
    require([a["channel_id"] for a in attempts] == ["A"], f"{first}: ожидалась одна попытка A")
    print(f"2. Повтор POST: тот же {first}, одна попытка A.", flush=True)

    env["TBPO_DEMO_ACCEPT_A"] = "false"
    run("up", "-d", "--no-deps", "--no-build", "--wait", "demo-channel")
    second = post_payment(base, "showcase-fallback")
    print(
        f"3. Канал A отключён для новых операций. Платёж {second}: ожидаем переход A → B.",
        flush=True,
    )
    attempts = completed_payment(base, second)["attempts"]
    require(
        [(a["channel_id"], a["outcome"]) for a in attempts]
        == [("A", "failed"), ("B", "succeeded")],
        f"{second}: неожиданные попытки {attempts}",
    )
    require(
        attempts[0]["fallback_allowed"]
        and attempts[0]["reason_code"] == "CHANNEL_NOT_ACCEPTED"
        and attempts[1]["decision"]["transition_reason"] == "confirmed_technical_failure"
        and "already_tried" in attempts[1]["decision"]["candidates"]["A"]["excluded"],
        f"{second}: отсутствует объяснение запасного маршрута",
    )
    card = f"{base}/panel/payments/{second}"
    with urlopen(card, timeout=5) as response:
        html = response.read().decode()
    require(
        all(
            label in html
            for label in (
                second,
                "Попытка 1 · Канал A",
                "Попытка 2 · Канал B",
                "Уже использован для этого платежа",
            )
        ),
        f"{second}: карточка не показывает сохранённый маршрут",
    )
    print(f"4. Карточка {card}\n   A не принял операцию; B подтвердил списание.", flush=True)
    run(
        "exec",
        "-T",
        "payment",
        "python",
        "-m",
        "payment.compare_routes",
        "--seed",
        "20261201",
        "--payments",
        "80",
        "--output",
        "/tmp/showcase.json",
    )
    report = json.loads(run("exec", "-T", "payment", "cat", "/tmp/showcase.json", capture=True))
    example = report["example"]
    require(
        example and example["cheapest"]["index"] == example["weighted"]["index"],
        "Нет общего примера для сравнения стратегий",
    )
    index = example["cheapest"]["index"]
    print(
        f"5. Платёж comparison-{index} одного и того же потока: "
        f"cheapest выбрал {example['cheapest']['attempts'][0]['channel']}, "
        f"weighted выбрал {example['weighted']['attempts'][0]['channel']}."
    )
    print(f"Панель: {base}/panel/payments")


if __name__ == "__main__":
    main()
