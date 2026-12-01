import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from contracts import (
    ATTEMPT_EVENTS,
    AttemptResult,
    AttemptResultUpdate,
    decode_execute_attempt,
    encode,
)
from payment.config import Settings
from payment.consumer import Record, store_record
from payment.db.models import ChannelHealth, InboxEvent, OutboxMessage, Payment, PaymentAttempt
from payment.recovery import recover_next
from payment.routing import ChannelPolicy
from payment.use_cases.create_payment import create_payment
from payment_test_support import api_client, payment_values
from sqlalchemy import func, select, update

pytestmark = pytest.mark.integration
TECH = (("fallback_allowed", b"true"), ("duration_ms", b"137"))


def config(db, **kwargs):
    return Settings(
        database_url=db.engine.url.render_as_string(hide_password=False), _env_file=None, **kwargs
    )


async def create(db, settings=None, key=None):
    async with db.sessions() as session:
        return await create_payment(
            session,
            idempotency_key=key or uuid4().hex,
            amount_minor=125000,
            currency="RUB",
            recipient="demo",
            settings=settings,
        )


async def commands(db, payment_id):
    async with db.sessions() as session:
        payloads = (
            await session.scalars(
                select(OutboxMessage.payload)
                .where(OutboxMessage.message_key == str(payment_id))
                .order_by(OutboxMessage.created_at)
            )
        ).all()
        return [decode_execute_attempt(json.dumps(x).encode()) for x in payloads]


def result_record(cmd, outcome="failed", reason="CHANNEL_NOT_ACCEPTED", headers=TECH, version=1):
    result = AttemptResult.new(
        cmd,
        occurred_at=datetime.now(UTC),
        outcome=outcome,
        reason_code=reason,
        provider_operation_id="op" if outcome == "succeeded" or version > 1 else None,
    )
    if version > 1:
        result = AttemptResultUpdate.from_result(result, version)
    return Record(ATTEMPT_EVENTS, 0, 0, str(cmd.payment_id).encode(), encode(result), headers)


async def stored(db, payment_id):
    async with db.sessions() as session:
        return await session.get(Payment, payment_id), list(
            (
                await session.scalars(
                    select(PaymentAttempt)
                    .where(PaymentAttempt.payment_id == payment_id)
                    .order_by(PaymentAttempt.number)
                )
            ).all()
        )


async def test_route_snapshot_get_and_post_replay(migrated_database):
    db = migrated_database
    settings = config(db)
    settings.channels["A"] = ChannelPolicy(fee_minor=1, max_amount_minor=100000)
    key = uuid4().hex
    payment_id = await create(db, settings, key)
    payment, attempts = await stored(db, payment_id)
    assert attempts[0].channel_id == "B"
    assert attempts[0].decision["candidates"]["A"]["excluded"] == ["amount_out_of_range"]
    settings.channels["A"] = ChannelPolicy(fee_minor=0)
    assert await create(db, settings, key) == payment_id
    after, after_attempts = await stored(db, payment_id)
    assert after.routing_decision == payment.routing_decision
    assert after_attempts[0].decision == attempts[0].decision
    assert len(await commands(db, payment_id)) == 1
    async with api_client(settings) as client:
        response = await client.get(f"/payments/{payment_id}")
    assert response.json()["attempts"][0]["decision"] == attempts[0].decision


async def test_no_route_waits_without_command_and_resumes(migrated_database):
    db = migrated_database
    now = datetime.now(UTC)
    async with db.sessions() as session, session.begin():
        await session.execute(
            update(ChannelHealth).values(opened_until=now + timedelta(seconds=30))
        )
    payment_id = await create(db)
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "routing" and attempts == []
    assert await commands(db, payment_id) == []
    assert all(
        x["excluded"] == ["circuit_open"] for x in payment.routing_decision["candidates"].values()
    )
    assert await recover_next(db, config(db), now=now + timedelta(seconds=31))
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "in_progress" and len(attempts) == 1
    assert attempts[0].decision["probe"] is True


async def test_duplicate_failure_creates_one_atomic_fallback(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    first = (await commands(db, payment_id))[0]
    failure = result_record(first)
    outcomes = await asyncio.gather(*(store_record(db, failure) for _ in range(10)))
    assert outcomes.count("accepted") == 1
    assert outcomes.count("duplicate") == 9
    payment, attempts = await stored(db, payment_id)
    assert [x.channel_id for x in attempts] == ["A", "B"]
    assert payment.status == "in_progress"
    assert attempts[0].technical_failure and attempts[0].duration_ms == 137
    assert attempts[1].decision["candidates"]["A"]["excluded"] == ["already_tried"]
    second = (await commands(db, payment_id))[1]
    assert (
        await store_record(db, result_record(second, "succeeded", "DEMO_SUCCESS", ())) == "accepted"
    )
    assert await store_record(db, failure) == "duplicate"
    assert (await stored(db, payment_id))[0].status == "succeeded"
    assert len(await commands(db, payment_id)) == 2


async def test_exhaustion_does_not_revisit_channels(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    for number, name in enumerate(("A", "B", "C")):
        cmd = (await commands(db, payment_id))[number]
        assert cmd.data.channel_id == name
        assert await store_record(db, result_record(cmd)) == "accepted"
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "failed" and len(attempts) == 3
    assert len(await commands(db, payment_id)) == 3


@pytest.mark.parametrize(
    "outcome,reason,headers,status",
    [
        ("failed", "DEMO_DECLINED", TECH, "failed"),
        ("failed", "CHANNEL_NOT_ACCEPTED", (), "failed"),
        (
            "failed",
            "CHANNEL_NOT_ACCEPTED",
            (("fallback_allowed", b"true"), ("fallback_allowed", b"false")),
            "failed",
        ),
        ("unknown", "CHANNEL_TIMEOUT", TECH, "needs_review"),
    ],
)
async def test_only_confirmed_permission_can_switch(
    migrated_database, outcome, reason, headers, status
):
    db = migrated_database
    payment_id = await create(db)
    cmd = (await commands(db, payment_id))[0]
    await store_record(db, result_record(cmd, outcome, reason, headers))
    payment, attempts = await stored(db, payment_id)
    assert payment.status == status and len(attempts) == 1
    assert len(await commands(db, payment_id)) == 1
    assert not attempts[0].technical_failure


@pytest.mark.parametrize("reverse", [False, True])
async def test_refinement_replaces_one_observation_and_keeps_duration(migrated_database, reverse):
    db = migrated_database
    payment_id = await create(db)
    cmd = (await commands(db, payment_id))[0]
    initial = result_record(cmd, "unknown", "CHANNEL_TIMEOUT", (("duration_ms", b"900"),))
    final = result_record(cmd, "succeeded", "CONFIRMED", (), 2)
    for record in [final, initial] if reverse else [initial, final]:
        await store_record(db, record)
    for record in (initial, final):
        assert await store_record(db, record) == "duplicate"
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "succeeded" and len(attempts) == 1
    assert attempts[0].duration_ms == 900 and attempts[0].stats_at is not None
    assert attempts[0].result_version == 2
    async with db.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(InboxEvent)) == 2


async def open_a(db):
    for _ in range(5):
        payment_id = await create(db)
        cmd = (await commands(db, payment_id))[0]
        assert cmd.data.channel_id == "A"
        await store_record(db, result_record(cmd))
    async with db.sessions() as session:
        return (await session.get(ChannelHealth, "A")).opened_until


@pytest.mark.parametrize("success", [False, True])
async def test_breaker_has_one_concurrent_probe_and_correct_reset(migrated_database, success):
    db = migrated_database
    deadline = await open_a(db)
    assert deadline > datetime.now(UTC)
    payment_id = await create(db)
    assert (await commands(db, payment_id))[0].data.channel_id == "B"
    async with db.sessions() as session, session.begin():
        await session.execute(
            update(ChannelHealth)
            .where(ChannelHealth.channel_id == "A")
            .values(opened_until=datetime.now(UTC) - timedelta(seconds=1))
        )
    ids = await asyncio.gather(*(create(db) for _ in range(12)))
    chosen = [(pid, (await commands(db, pid))[0]) for pid in ids]
    probes = [cmd for _, cmd in chosen if cmd.data.channel_id == "A"]
    assert len(probes) == 1
    await store_record(
        db,
        result_record(
            probes[0],
            "succeeded" if success else "failed",
            "DEMO_SUCCESS" if success else "CHANNEL_NOT_ACCEPTED",
        ),
    )
    async with db.sessions() as session:
        state = await session.get(ChannelHealth, "A")
        assert state.probe_attempt_id is None
        assert (state.opened_until is None) is success
    next_id = await create(db)
    next_cmd = (await commands(db, next_id))[0]
    assert next_cmd.data.channel_id == ("A" if success else "B")
    if success:
        await store_record(db, result_record(next_cmd, "succeeded", "DEMO_SUCCESS", ()))
        async with db.sessions() as session:
            assert (await session.get(ChannelHealth, "A")).opened_until is None


async def test_weighted_reads_database_window_and_exposes_scores(migrated_database):
    db = migrated_database
    now = datetime.now(UTC)
    async with db.sessions() as session, session.begin():
        for name, success_count, latency in (("A", 10, 1000), ("B", 20, 10)):
            for i in range(20):
                values = payment_values()
                session.add(Payment(**values))
                await session.flush()
                session.add(
                    PaymentAttempt(
                        payment_id=values["id"],
                        number=1,
                        channel_id=name,
                        outcome="succeeded" if i < success_count else "failed",
                        duration_ms=latency,
                        stats_at=now,
                    )
                )
        values = payment_values()
        session.add(Payment(**values))
        await session.flush()
        session.add(
            PaymentAttempt(
                payment_id=values["id"],
                number=1,
                channel_id="B",
                outcome="failed",
                duration_ms=999999,
                stats_at=now - timedelta(minutes=6),
            )
        )
    cheapest = await create(db, config(db))
    weighted = await create(db, config(db, routing_strategy="weighted"))
    assert (await commands(db, cheapest))[0].data.channel_id == "A"
    _, attempts = await stored(db, weighted)
    assert attempts[0].channel_id == "B"
    decision = attempts[0].decision
    assert decision["candidates"]["B"]["sample_size"] == 20
    assert decision["candidates"]["B"]["p95_ms"] == 10
    assert decision["candidates"]["B"]["score"] < decision["candidates"]["A"]["score"]


async def test_last_twenty_threshold_ignores_payer_declines_and_duplicate_events(migrated_database):
    db = migrated_database
    events = []
    # Alternating failures and success: no run of five, exactly 50% is allowed.
    for i in range(20):
        payment_id = await create(db)
        cmd = (await commands(db, payment_id))[0]
        assert cmd.data.channel_id == "A"
        record = (
            result_record(cmd)
            if i % 2 == 0
            else result_record(cmd, "succeeded", "DEMO_SUCCESS", ())
        )
        events.append(record)
        await store_record(db, record)
    async with db.sessions() as session:
        assert (await session.get(ChannelHealth, "A")).opened_until is None
    # Duplicate delivery cannot make the twenty-result sample longer.
    for record in events:
        assert await store_record(db, record) == "duplicate"
    for outcome, reason, headers in (
        ("failed", "DEMO_DECLINED", TECH),
        ("failed", "CHANNEL_NOT_ACCEPTED", TECH),
    ):
        payment_id = await create(db)
        await store_record(
            db, result_record((await commands(db, payment_id))[0], outcome, reason, headers)
        )
    # The payer decline did not count as a technical failure; still exactly 10/20.
    async with db.sessions() as session:
        assert (await session.get(ChannelHealth, "A")).opened_until is None
    for _ in range(2):
        payment_id = await create(db)
        await store_record(db, result_record((await commands(db, payment_id))[0]))
    async with db.sessions() as session:
        assert (await session.get(ChannelHealth, "A")).opened_until > datetime.now(UTC)


async def test_changed_headers_cannot_authorize_fallback_after_original_event(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    cmd = (await commands(db, payment_id))[0]
    original = result_record(cmd, headers=())
    assert await store_record(db, original) == "accepted"

    assert await store_record(db, replace(original, headers=TECH)) == "rejected"
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "failed" and len(attempts) == 1
    assert not attempts[0].fallback_allowed
