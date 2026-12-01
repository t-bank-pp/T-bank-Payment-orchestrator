"""Run both live Payment policies against identical seeded synthetic channel responses."""

import argparse
import asyncio
import hashlib
import json
import os
import random
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

import asyncpg
from contracts import AttemptResult, AttemptResultUpdate, decode_execute_attempt
from sqlalchemy import select
from sqlalchemy.engine import make_url

from payment.config import Settings
from payment.db.models import OutboxMessage, Payment, PaymentAttempt
from payment.db.session import Database
from payment.result_metadata import ResultMetadata
from payment.routing import ChannelId, ChannelPolicy, Strategy
from payment.use_cases.apply_attempt_result import apply_attempt_result
from payment.use_cases.create_payment import create_payment

START = datetime(2026, 1, 1, tzinfo=UTC)
SCENARIO_CHANNELS: dict[ChannelId, ChannelPolicy] = {
    "A": ChannelPolicy(fee_minor=10, default_latency_ms=100),
    "B": ChannelPolicy(fee_minor=20, default_latency_ms=150),
    "C": ChannelPolicy(fee_minor=35, default_latency_ms=200),
}


def generate(seed: int, count: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    flow = []
    for index in range(count):
        responses = {}
        for channel in ("A", "B", "C"):
            draw = rng.random()
            outage = channel == "A" and 60 <= index < 120
            if outage or (channel == "A" and draw < 0.26):
                outcome = "technical_failure"
            elif draw > 0.98:
                outcome = "payer_decline"
            elif draw > 0.96:
                outcome = "timeout_then_success"
            else:
                outcome = "succeeded"
            responses[channel] = {
                "outcome": outcome,
                "duration_ms": rng.randint(400, 800) if channel == "A" else rng.randint(40, 100),
            }
        flow.append(
            {"index": index, "amount_minor": rng.randint(100, 100000), "responses": responses}
        )
    return flow


@asynccontextmanager
async def isolated_database(url_text: str) -> AsyncIterator[Database]:
    url = make_url(url_text)
    admin = await asyncpg.connect(
        url.set(drivername="postgresql", database="postgres").render_as_string(hide_password=False),
        timeout=5,
    )
    name = "tbpo_compare_" + uuid4().hex
    db = None
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        target = url.set(database=name).render_as_string(hide_password=False)
        # The repository root contains alembic.ini; run the module from that directory.
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "alembic",
            "upgrade",
            "head",
            env={**os.environ, "PAYMENT_DATABASE_URL": target},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        stdout, stderr = await process.communicate()
        if process.returncode:
            raise RuntimeError("Comparison migrations failed: " + (stdout + stderr).decode())
        db = Database(Settings(database_url=target, _env_file=None))
        yield db
    finally:
        if db:
            await db.close()
        await admin.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname=$1 AND pid<>pg_backend_pid()",
            name,
        )
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}"')
        await admin.close()


async def run_strategy(
    db: Database, strategy: Strategy, flow: list[dict[str, Any]]
) -> dict[str, Any]:
    settings = Settings(
        database_url=db.engine.url.render_as_string(hide_password=False),
        channels=SCENARIO_CHANNELS,
        routing_strategy=strategy,
        _env_file=None,
    )
    completed, attempts_total, cost = 0, 0, 0
    traces = []
    for item in flow:
        now = START + timedelta(seconds=item["index"])
        async with db.sessions() as session:
            payment_id = await create_payment(
                session,
                idempotency_key=f"comparison-{item['index']}",
                amount_minor=item["amount_minor"],
                currency="RUB",
                recipient="synthetic-comparison",
                settings=settings,
                now=now,
            )
        handled = set()
        trace = []
        debits = 0
        while True:
            async with db.sessions() as session:
                payment = await session.get(Payment, payment_id)
                attempt = await session.scalar(
                    select(PaymentAttempt)
                    .where(PaymentAttempt.payment_id == payment_id)
                    .order_by(PaymentAttempt.number.desc())
                    .limit(1)
                )
                if attempt is None or attempt.attempt_id in handled:
                    if payment is not None and payment.status == "routing":
                        raise RuntimeError(
                            "Comparison scenario unexpectedly exhausted all available routes"
                        )
                    break
                payload = await session.scalar(
                    select(OutboxMessage.payload).where(
                        OutboxMessage.payload["attempt_id"].astext == str(attempt.attempt_id)
                    )
                )
                if payload is None:
                    raise RuntimeError("Attempt without command")
                command = decode_execute_attempt(json.dumps(payload).encode())
                decision = attempt.decision
            handled.add(command.attempt_id)
            response = item["responses"][command.data.channel_id]
            kind = response["outcome"]
            technical = kind == "technical_failure"
            outcome: Literal["succeeded", "failed", "unknown"] = (
                "failed"
                if technical or kind == "payer_decline"
                else "unknown"
                if kind == "timeout_then_success"
                else "succeeded"
            )
            reason = (
                "CHANNEL_NOT_ACCEPTED"
                if technical
                else "DEMO_DECLINED"
                if kind == "payer_decline"
                else "CHANNEL_TIMEOUT"
                if outcome == "unknown"
                else "DEMO_SUCCESS"
            )
            result = AttemptResult.new(
                command, occurred_at=now, outcome=outcome, reason_code=reason
            )
            async with db.sessions() as session, session.begin():
                await apply_attempt_result(
                    session,
                    result,
                    metadata=ResultMetadata(technical, response["duration_ms"]),
                    settings=settings,
                    now=now,
                )
            if kind == "timeout_then_success":
                confirmation = AttemptResult.new(
                    command,
                    occurred_at=now + timedelta(milliseconds=1),
                    outcome="succeeded",
                    reason_code="CONFIRMED",
                    provider_operation_id=f"synthetic-{item['index']}",
                )
                async with db.sessions() as session, session.begin():
                    await apply_attempt_result(
                        session,
                        AttemptResultUpdate.from_result(confirmation, 2),
                        settings=settings,
                        now=now,
                    )
            if kind in {"succeeded", "timeout_then_success"}:
                debits += 1
                cost += decision["candidates"][command.data.channel_id]["cost_minor"]
            trace.append(
                {"channel": command.data.channel_id, "response": response, "decision": decision}
            )
        if debits > 1:
            raise RuntimeError("Double debit in comparison")
        async with db.sessions() as session:
            payment = await session.get(Payment, payment_id)
            if payment is None or payment.status not in {"succeeded", "failed"}:
                raise RuntimeError("Comparison payment did not finish")
            completed += payment.status == "succeeded"
            if (payment.status == "succeeded") != (debits == 1):
                raise RuntimeError("Payment and synthetic ledger disagree")
        attempts_total += len(handled)
        traces.append(
            {"index": item["index"], "amount_minor": item["amount_minor"], "attempts": trace}
        )
    return {
        "strategy": strategy,
        "payments": len(flow),
        "succeeded": completed,
        "success_rate": completed / len(flow),
        "mean_attempts": attempts_total / len(flow),
        "total_cost_minor": cost,
        "traces": traces,
    }


async def compare(url: str, seed: int, count: int) -> dict[str, Any]:
    flow = generate(seed, count)
    results = []
    for strategy in ("cheapest", "weighted"):
        async with isolated_database(url) as db:
            results.append(await run_strategy(db, strategy, flow))
    differing = next(
        (
            i
            for i in range(count)
            if results[0]["traces"][i]["attempts"][0]["channel"]
            != results[1]["traces"][i]["attempts"][0]["channel"]
        ),
        None,
    )
    example = (
        None
        if differing is None
        else {result["strategy"]: result["traces"][differing] for result in results}
    )
    return {
        "input_sha256": hashlib.sha256(json.dumps(flow, sort_keys=True).encode()).hexdigest(),
        "seed": seed,
        "payments": count,
        "start": START.isoformat(),
        "channels": {name: policy.model_dump() for name, policy in SCENARIO_CHANNELS.items()},
        "scenario": (
            "A: technical refusal for draw<0.26 and payments [60,120); all: "
            "payer decline draw>0.98, timeout with later success 0.96<draw<=0.98, "
            "otherwise success. Precomputed per payment/channel; one payment per virtual "
            "second. A latency 400..800ms, B/C 40..100ms. Fee charged only on successful debit."
        ),
        "results": [{k: v for k, v in result.items() if k != "traces"} for result in results],
        "example": example,
    }


def markdown(report: dict[str, Any]) -> str:
    lines = [
        "# Сравнение стратегий маршрутизации",
        "",
        f"Seed: **{report['seed']}**. Платежей в каждом прогоне: **{report['payments']}**.",
        "",
        "Прогон использует настоящие сценарии Payment и отдельную чистую PostgreSQL "
        "для каждой стратегии. Ответы каналов синтетические и заранее одинаковы для обеих "
        "стратегий. Kafka и реальные HTTP-вызовы в этом сравнении не участвуют; "
        "это не нагрузочный тест.",
        "",
        "| Стратегия | Успешные платежи | Среднее число попыток | Комиссия, коп. |",
        "|---|---:|---:|---:|",
    ]
    for result in report["results"]:
        lines.append(
            f"| {result['strategy']} | {result['succeeded']}/{result['payments']} "
            f"({result['success_rate']:.2%}) | {result['mean_attempts']:.3f} | "
            f"{result['total_cost_minor']} |"
        )
    lines += [
        "",
        "Комиссия начисляется за успешное списание; подтверждённый технический отказ и отказ "
        "плательщика стоят 0. Суммы платежей не входят в комиссию. Таймаут уточняется на том же "
        "канале. Для каждого платежа проверены итоговый статус "
        "и максимум одно синтетическое списание.",
        "",
        "Параметры, расписание сбоев и снимки конкретного различающегося решения сохранены "
        "в соседнем JSON. Время виртуальное: один платёж в секунду, окно показателей — пять "
        "минут. Стоимости фиксированные: A — 10, B — 20, C — 35 коп.; начальные оценки "
        "задержки — 100/150/200 мс. Фактическая задержка A — 400–800 мс, B/C — 40–100 мс. "
        "A недоступен на платежах 60–119 и с вероятностью 26% вне этого интервала. "
        "Полное правило генерации хранится в поле scenario JSON.",
    ]
    if report["example"]:
        lines += ["", "## Пример разных решений", ""]
        for strategy, trace in report["example"].items():
            first = trace["attempts"][0]
            lines.append(
                f"Платёж №{trace['index']}, {trace['amount_minor']} коп.: {strategy} "
                f"выбрал {first['channel']}; ответ — {first['response']['outcome']}. "
                f"Путь: {' → '.join(x['channel'] for x in trace['attempts'])}."
            )
            for name, data in first["decision"]["candidates"].items():
                if not data["excluded"]:
                    if strategy == "cheapest":
                        lines.append(
                            f"- {name}: комиссия {data['cost_minor']} коп.; выбор по цене."
                        )
                        continue
                    lines.append(
                        f"- {name}: комиссия {data['cost_minor']} коп., p95 {data['p95_ms']} мс, "
                        f"выборка {data['sample_size']}, доля успехов для оценки "
                        f"{data['scoring_success_rate']:.3f}, score {data['score']:.3f}."
                    )
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=20261201)
    parser.add_argument("--payments", type=int, default=500)
    parser.add_argument("--output", type=Path, default=Path("docs/routing-comparison.json"))
    args = parser.parse_args()
    if args.payments < 1:
        parser.error("--payments must be positive")
    url = os.getenv("TEST_DATABASE_URL") or Settings().database_url.get_secret_value()
    report = asyncio.run(compare(url, args.seed, args.payments))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    args.output.with_suffix(".md").write_text(markdown(report))
    print(markdown(report))


if __name__ == "__main__":
    main()
