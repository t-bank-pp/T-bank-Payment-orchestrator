"""Route under a payment lock; breaker probe reservations share its transaction."""

from datetime import UTC, datetime, timedelta
from typing import cast
from uuid import uuid4

from sqlalchemy import case, func, select, true
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payment.db.models import ChannelHealth, Payment, PaymentAttempt
from payment.routing import (
    ChannelId,
    ChannelMetrics,
    ChannelPolicy,
    Observation,
    Strategy,
    choose_route,
    default_channels,
    should_open,
)
from payment.use_cases.create_first_attempt import create_attempt


async def lock_health(session: AsyncSession) -> dict[str, ChannelHealth]:
    # A stable lock order across all workers prevents two concurrent half-open probes.
    rows = (
        await session.scalars(
            select(ChannelHealth).order_by(ChannelHealth.channel_id).with_for_update()
        )
    ).all()
    if len(rows) < 3:
        await session.execute(
            insert(ChannelHealth)
            .values([{"channel_id": x} for x in ("A", "B", "C")])
            .on_conflict_do_nothing()
        )
        rows = (
            await session.scalars(
                select(ChannelHealth).order_by(ChannelHealth.channel_id).with_for_update()
            )
        ).all()
    return {row.channel_id: row for row in rows}


def observation(attempt: PaymentAttempt) -> Observation:
    return Observation(
        attempt.outcome == "succeeded", attempt.technical_failure, attempt.duration_ms
    )


async def update_health(session: AsyncSession, attempt: PaymentAttempt, now: datetime) -> None:
    health = (await lock_health(session))[attempt.channel_id]
    if health.probe_attempt_id == attempt.attempt_id:
        if attempt.outcome == "unknown":
            return
        health.probe_attempt_id = health.probe_until = None
        health.opened_until = now + timedelta(seconds=30) if attempt.technical_failure else None
        if not attempt.technical_failure:
            health.reset_at = now
        return
    history = (
        await session.scalars(
            select(PaymentAttempt)
            .where(
                PaymentAttempt.channel_id == attempt.channel_id,
                PaymentAttempt.stats_at.is_not(None),
                (PaymentAttempt.stats_at > health.reset_at) if health.reset_at else true(),
            )
            .order_by(PaymentAttempt.stats_at.desc(), PaymentAttempt.attempt_id.desc())
            .limit(20)
        )
    ).all()
    # Keep an already-open deadline stable; new deliveries must not prolong it forever.
    if health.opened_until is None and should_open([observation(x) for x in history]):
        health.opened_until = now + timedelta(seconds=30)


async def route_payment(
    session: AsyncSession,
    payment: Payment,
    *,
    channels: dict[ChannelId, ChannelPolicy] | None = None,
    strategy: Strategy = "cheapest",
    recovery_interval: float = 30,
    now: datetime | None = None,
    transition_reason: str = "initial",
) -> PaymentAttempt | None:
    now = now or datetime.now(UTC)
    channels = channels if channels is not None else default_channels()
    attempts = list(
        (
            await session.scalars(
                select(PaymentAttempt)
                .where(PaymentAttempt.payment_id == payment.id)
                .order_by(PaymentAttempt.number)
            )
        ).all()
    )
    tried = {x.channel_id for x in attempts}
    health = await lock_health(session)
    unavailable = {}
    for name, state in health.items():
        if state.opened_until is not None and state.opened_until > now:
            unavailable[name] = "circuit_open"
        elif state.probe_until is not None and state.probe_until > now:
            unavailable[name] = "probe_in_flight"
    summaries: dict[str, ChannelMetrics] = {}
    rows = (
        await session.execute(
            select(
                PaymentAttempt.channel_id,
                func.count(),
                func.sum(case((PaymentAttempt.outcome == "succeeded", 1), else_=0)),
                func.percentile_disc(0.95)
                .within_group(PaymentAttempt.duration_ms)
                .filter(PaymentAttempt.duration_ms.is_not(None)),
            )
            .where(PaymentAttempt.stats_at >= now - timedelta(minutes=5))
            .group_by(PaymentAttempt.channel_id)
        )
    ).all()
    summaries = {
        name: ChannelMetrics(count, successes, latency) for name, count, successes, latency in rows
    }
    decision = choose_route(
        payment.amount_minor,
        channels,
        strategy=strategy,
        tried=tried,
        unavailable=unavailable,
        summaries=summaries,
    )
    decision["decided_at"] = now.isoformat()
    decision["transition_reason"] = transition_reason
    decision["health"] = {
        name: {
            "opened_until": state.opened_until.isoformat() if state.opened_until else None,
            "probe_attempt_id": str(state.probe_attempt_id) if state.probe_attempt_id else None,
        }
        for name, state in health.items()
    }
    payment.routing_decision = decision
    name = decision["selected_channel"]
    if name is None:
        # Exhausted/permanently ineligible routes cannot recover with a timer alone.
        permanent = all(
            set(item["excluded"]) & {"already_tried", "disabled", "amount_out_of_range"}
            for item in decision["candidates"].values()
        )
        payment.status = "failed" if attempts and permanent else "routing"
        payment.next_route_at = now + timedelta(seconds=10) if payment.status == "routing" else None
        await session.flush()
        return None
    state = health[name]
    attempt_id = uuid4()
    if state.opened_until is not None:
        state.probe_attempt_id = attempt_id
        state.probe_until = now + timedelta(seconds=120)
        decision["probe"] = True
    else:
        decision["probe"] = False
    number = attempts[-1].number + 1 if attempts else 1
    attempt = await create_attempt(
        session,
        payment,
        channel_id=cast(ChannelId, name),
        number=number,
        decision=decision,
        attempt_id=attempt_id,
    )
    attempt.next_recovery_at = now + timedelta(seconds=recovery_interval)
    payment.status = "in_progress"
    payment.next_route_at = None
    await session.flush()
    return attempt
