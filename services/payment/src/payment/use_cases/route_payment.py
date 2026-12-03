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


async def read_health(session: AsyncSession) -> dict[str, ChannelHealth]:
    # Healthy traffic only reads committed availability; reserve a row only for a probe.
    rows = (await session.scalars(select(ChannelHealth).order_by(ChannelHealth.channel_id))).all()
    if len(rows) < 3:
        await session.execute(
            insert(ChannelHealth)
            .values([{"channel_id": x} for x in ("A", "B", "C")])
            .on_conflict_do_nothing()
        )
        rows = (
            await session.scalars(select(ChannelHealth).order_by(ChannelHealth.channel_id))
        ).all()
    return {row.channel_id: row for row in rows}


async def update_health(session: AsyncSession, attempt: PaymentAttempt, now: datetime) -> None:
    health = await session.scalar(
        select(ChannelHealth)
        .where(ChannelHealth.channel_id == attempt.channel_id)
        .with_for_update()
    )
    if health is None:
        await read_health(session)
        health = await session.scalar(
            select(ChannelHealth)
            .where(ChannelHealth.channel_id == attempt.channel_id)
            .with_for_update()
        )
    if health is None:
        raise RuntimeError("Missing channel health")
    if health.probe_attempt_id == attempt.attempt_id:
        if attempt.outcome == "unknown":
            return
        health.probe_attempt_id = health.probe_until = None
        health.opened_until = now + timedelta(seconds=30) if attempt.technical_failure else None
        if not attempt.technical_failure:
            health.reset_at = now
        return
    history = (
        await session.execute(
            select(PaymentAttempt.outcome, PaymentAttempt.technical_failure)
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
    if health.opened_until is None and should_open(
        [Observation(outcome == "succeeded", failed, None) for outcome, failed in history]
    ):
        health.opened_until = now + timedelta(seconds=30)


async def channel_metrics(session: AsyncSession, now: datetime) -> dict[str, ChannelMetrics]:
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
    return {
        name: ChannelMetrics(count, successes, latency) for name, count, successes, latency in rows
    }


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
    saved = payment.routing_decision or {}
    requested = saved.get("requested_strategy")
    previous = requested or saved.get("strategy")
    if previous in ("cheapest", "weighted"):
        strategy = previous
    now = now or datetime.now(UTC)
    channels = channels if channels is not None else default_channels()
    if payment.panel_settings:
        channels = {
            key: policy.model_copy(
                update={
                    "fee_minor": payment.panel_settings[key]["fee_minor"],
                    "fee_bps": payment.panel_settings[key]["fee_bps"],
                }
            )
            for key, policy in channels.items()
        }
    # Initial routing runs inside the transaction that just inserted the payment.
    attempts = []
    if transition_reason != "initial":
        attempts = list(
            (
                await session.execute(
                    select(PaymentAttempt.number, PaymentAttempt.channel_id)
                    .where(PaymentAttempt.payment_id == payment.id)
                    .order_by(PaymentAttempt.number)
                )
            ).all()
        )
    tried = {x.channel_id for x in attempts}
    health = await read_health(session)
    unavailable = {}
    for name, state in health.items():
        if state.opened_until is not None and state.opened_until > now:
            unavailable[name] = "circuit_open"
        elif state.probe_until is not None and state.probe_until > now:
            unavailable[name] = "probe_in_flight"
    summaries = await channel_metrics(session, now) if strategy == "weighted" else {}
    attempt_id = uuid4()
    while True:
        decision = choose_route(
            payment.amount_minor,
            channels,
            strategy=strategy,
            tried=tried,
            unavailable=unavailable,
            summaries=summaries,
        )
        name = decision["selected_channel"]
        if name is None or health[name].opened_until is None:
            decision["probe"] = False
            break
        # Never wait while holding another channel's health lock during fallback.
        # A concurrent probe/statistics writer makes this alternative temporarily busy.
        locked_health = await session.scalar(
            select(ChannelHealth)
            .where(ChannelHealth.channel_id == name)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        if locked_health is None:
            unavailable[name] = "probe_in_flight"
            continue
        health[name] = locked_health
        if locked_health.opened_until is not None and locked_health.opened_until > now:
            unavailable[name] = "circuit_open"
            continue
        if locked_health.probe_until is not None and locked_health.probe_until > now:
            unavailable[name] = "probe_in_flight"
            continue
        decision["probe"] = locked_health.opened_until is not None
        if decision["probe"]:
            locked_health.probe_attempt_id = attempt_id
            locked_health.probe_until = now + timedelta(seconds=120)
        break
    decision["decided_at"] = now.isoformat()
    decision["transition_reason"] = transition_reason
    decision["health"] = {
        name: {
            "opened_until": state.opened_until.isoformat() if state.opened_until else None,
            "probe_attempt_id": str(state.probe_attempt_id) if state.probe_attempt_id else None,
        }
        for name, state in health.items()
    }
    if requested is not None:
        decision["requested_strategy"] = requested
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
    number = attempts[-1].number + 1 if attempts else 1
    attempt = await create_attempt(
        session,
        payment,
        channel_id=cast(ChannelId, name),
        number=number,
        decision=decision,
        attempt_id=attempt_id,
        next_recovery_at=now + timedelta(seconds=recovery_interval),
    )
    payment.status = "in_progress"
    payment.next_route_at = None
    await session.flush()
    return attempt
