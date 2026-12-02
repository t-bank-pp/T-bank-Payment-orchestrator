import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from payment.consumer import store_record
from payment.db.models import InboxEvent, OutboxMessage, Payment, PaymentAttempt
from payment.recovery import recover_next
from sqlalchemy import event, func, select, update
from test_routing_storage import commands, config, create, result_record, stored

pytestmark = pytest.mark.integration


async def ack(db, at):
    async with db.sessions() as session, session.begin():
        await session.execute(update(OutboxMessage).values(published_at=at))


async def due(db, at):
    async with db.sessions() as session, session.begin():
        await session.execute(update(PaymentAttempt).values(next_recovery_at=at))


async def test_three_replays_reuse_original_command_and_accept_late_success(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    original = (await commands(db, payment_id))[0]
    now = datetime.now(UTC) + timedelta(seconds=31)
    for count in range(1, 4):
        await ack(db, now - timedelta(seconds=31))
        assert await recover_next(db, config(db), now=now)
        payment, attempts = await stored(db, payment_id)
        assert payment.status == "in_progress"
        assert len(attempts) == 1 and attempts[0].recovery_count == count
        assert (await commands(db, payment_id))[0] == original
        now += timedelta(seconds=31)
    await ack(db, now - timedelta(seconds=31))
    assert await recover_next(db, config(db), now=now)
    assert (await stored(db, payment_id))[0].status == "needs_review"
    assert (
        await store_record(db, result_record(original, "succeeded", "DEMO_SUCCESS", ()))
        == "accepted"
    )
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "succeeded" and len(attempts) == 1
    assert len(await commands(db, payment_id)) == 1


async def test_broker_outage_does_not_spend_recovery_budget(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    now = datetime.now(UTC)
    for _ in range(5):
        now += timedelta(seconds=31)
        assert await recover_next(db, config(db), now=now)
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "in_progress" and attempts[0].recovery_count == 0


async def test_timer_and_late_result_cannot_create_another_attempt(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    cmd = (await commands(db, payment_id))[0]
    now = datetime.now(UTC)
    await ack(db, now - timedelta(seconds=31))
    await due(db, now - timedelta(seconds=1))
    await asyncio.gather(
        recover_next(db, config(db), now=now),
        store_record(db, result_record(cmd, "succeeded", "DEMO_SUCCESS", ())),
    )
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "succeeded" and len(attempts) == 1
    assert len(await commands(db, payment_id)) == 1
    assert not await recover_next(db, config(db), now=now + timedelta(seconds=60))


async def test_unknown_stays_on_executor_reconciliation(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    cmd = (await commands(db, payment_id))[0]
    await store_record(db, result_record(cmd, "unknown", "CHANNEL_TIMEOUT", ()))
    assert not await recover_next(db, config(db), now=datetime.now(UTC) + timedelta(days=1))
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "needs_review" and len(attempts) == 1
    assert attempts[0].recovery_count == 0


async def test_due_queues_skip_future_timers_and_respect_payment_lock(migrated_database):
    db = migrated_database
    future_ids = [await create(db) for _ in range(25)]
    legacy_id, due_id = await create(db), await create(db)
    now = datetime.now(UTC)
    await ack(db, now - timedelta(seconds=31))
    async with db.sessions() as session, session.begin():
        await session.execute(
            update(PaymentAttempt).values(next_recovery_at=now + timedelta(days=1))
        )
        await session.execute(
            update(PaymentAttempt)
            .where(PaymentAttempt.payment_id == legacy_id)
            .values(next_recovery_at=None, created_at=now - timedelta(seconds=31))
        )
        await session.execute(
            update(PaymentAttempt)
            .where(PaymentAttempt.payment_id == due_id)
            .values(next_recovery_at=now - timedelta(seconds=1))
        )
    # A busy legacy parent must not block recovery of an unrelated expired timer.
    async with db.sessions() as locked, locked.begin():
        await locked.scalar(select(Payment).where(Payment.id == legacy_id).with_for_update())
        assert await asyncio.wait_for(recover_next(db, config(db), now=now), timeout=5)
        assert (await stored(db, due_id))[1][0].recovery_count == 1
        assert not await recover_next(db, config(db), now=now)
    assert await recover_next(db, config(db), now=now)
    assert (await stored(db, legacy_id))[1][0].recovery_count == 1
    assert not await recover_next(db, config(db), now=now)
    for payment_id in future_ids:
        payment, attempts = await stored(db, payment_id)
        assert payment.status == "in_progress" and attempts[0].recovery_count == 0
        assert len(await commands(db, payment_id)) == 1


async def test_failure_fallback_inbox_and_statistics_roll_back_together(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    cmd = (await commands(db, payment_id))[0]

    def fail_new_command(conn, cursor, statement, params, context, many):
        if statement.startswith("INSERT INTO outbox"):
            raise RuntimeError("Injected fallback command failure")

    event.listen(db.engine.sync_engine, "before_cursor_execute", fail_new_command)
    try:
        with pytest.raises(RuntimeError, match="Injected"):
            await store_record(db, result_record(cmd))
    finally:
        event.remove(db.engine.sync_engine, "before_cursor_execute", fail_new_command)
    payment, attempts = await stored(db, payment_id)
    assert payment.status == "in_progress" and len(attempts) == 1
    assert attempts[0].outcome is None and attempts[0].stats_at is None
    async with db.sessions() as session:
        assert await session.scalar(select(func.count()).select_from(InboxEvent)) == 0
    assert len(await commands(db, payment_id)) == 1
    assert await store_record(db, result_record(cmd)) == "accepted"
    assert len((await stored(db, payment_id))[1]) == 2
