"""Bounded recovery of missing outcomes; never replace an uncertain attempt."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta

from contracts import ATTEMPT_COMMANDS
from sqlalchemy import or_, select

from payment.config import Settings
from payment.db.models import OutboxMessage, Payment, PaymentAttempt
from payment.db.session import Database
from payment.use_cases.route_payment import route_payment

logger = logging.getLogger(__name__)


async def recover_next(
    database: Database, settings: Settings, *, now: datetime | None = None
) -> bool:
    now = now or datetime.now(UTC)
    interval = timedelta(seconds=settings.recovery_interval)
    # All paths lock payment before attempts and outbox, including result consumption.
    async with database.sessions() as session, session.begin():
        payment = await session.scalar(
            select(Payment)
            .where(
                Payment.status == "routing",
                or_(Payment.next_route_at.is_(None), Payment.next_route_at <= now),
            )
            .order_by(Payment.next_route_at.asc().nullsfirst(), Payment.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if payment is None:
            # Legacy attempts have no timer. Their small partial index is separate
            # from the active timer queue; future timers are never rescanned here.
            for legacy in (True, False):
                query = (
                    select(Payment)
                    .join(PaymentAttempt, PaymentAttempt.payment_id == Payment.id)
                    .where(
                        Payment.status.in_(["in_progress", "pending"]),
                        PaymentAttempt.outcome.is_(None),
                    )
                )
                if legacy:
                    query = query.where(
                        PaymentAttempt.next_recovery_at.is_(None),
                        PaymentAttempt.created_at <= now - interval,
                    ).order_by(PaymentAttempt.created_at, PaymentAttempt.payment_id)
                else:
                    query = query.where(PaymentAttempt.next_recovery_at <= now).order_by(
                        PaymentAttempt.next_recovery_at, PaymentAttempt.payment_id
                    )
                payment = await session.scalar(
                    query.limit(1).with_for_update(of=Payment, skip_locked=True)
                )
                if payment is not None:
                    break
        if payment is None:
            return False
        if payment.status == "routing":
            await route_payment(
                session,
                payment,
                channels=settings.channels,
                strategy=settings.routing_strategy,
                recovery_interval=settings.recovery_interval,
                now=now,
                transition_reason="waiting_for_route",
            )
            return True
        attempt = await session.scalar(
            select(PaymentAttempt)
            .where(PaymentAttempt.payment_id == payment.id)
            .order_by(PaymentAttempt.number.desc())
            .limit(1)
            .with_for_update()
        )
        if attempt is None or attempt.outcome is not None:
            return False
        message = await session.scalar(
            select(OutboxMessage)
            .where(
                OutboxMessage.topic == ATTEMPT_COMMANDS,
                OutboxMessage.message_key == str(payment.id),
                OutboxMessage.payload["attempt_id"].astext == str(attempt.attempt_id),
            )
            .with_for_update()
        )
        if message is None:
            payment.status = "needs_review"
            payment.version += 1
            return True
        if message.published_at is None or message.published_at + interval > now:
            # Broker downtime does not consume the retry budget. Wait after each ACK.
            attempt.next_recovery_at = now + interval
            return True
        if attempt.recovery_count >= 3:
            payment.status = "needs_review"
            payment.version += 1
            attempt.next_recovery_at = None
            return True
        message.published_at = None
        attempt.recovery_count += 1
        attempt.next_recovery_at = now + interval
        return True


async def run_recovery(database: Database, settings: Settings, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            # Bounded batches let shutdown and publication make progress under backlog.
            for _ in range(50):
                if stop.is_set():
                    break
                async with asyncio.timeout(settings.consumer_processing_timeout):
                    recovered = await recover_next(database, settings)
                if not recovered:
                    break
        except Exception as exc:
            logger.warning("Recovery cycle failed: %s", type(exc).__name__)
        try:
            async with asyncio.timeout(settings.recovery_poll_interval):
                await stop.wait()
        except TimeoutError:
            pass
