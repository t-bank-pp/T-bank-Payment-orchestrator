import hashlib
import json
from datetime import datetime
from typing import Literal
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from payment.config import Settings
from payment.db.payments import find_payment_by_key, insert_payment_if_new
from payment.routing import Strategy
from payment.use_cases.create_first_attempt import create_first_attempt
from payment.use_cases.route_payment import route_payment


class IdempotencyConflict(Exception):
    pass


async def create_payment(
    session: AsyncSession,
    *,
    idempotency_key: str,
    amount_minor: int,
    currency: str,
    recipient: str,
    channel_id: Literal["A", "B", "C"] | None = None,
    settings: Settings | None = None,
    routing_strategy: Strategy | None = None,
    now: datetime | None = None,
) -> UUID:
    """Accept validated, normalized fields and commit the whole payment atomically."""
    fields: dict[str, int | str] = {
        "amount_minor": amount_minor,
        "currency": currency,
        "recipient": recipient,
    }
    if routing_strategy is not None:
        fields["routing_strategy"] = routing_strategy
    canonical_body = json.dumps(
        fields,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    request_hash = hashlib.sha256(canonical_body.encode("utf-8")).hexdigest()

    async with session.begin():
        payment = await insert_payment_if_new(
            session,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            amount_minor=amount_minor,
            currency=currency,
            recipient=recipient,
        )
        if payment is None:
            # A new statement sees the committed winner at READ COMMITTED isolation.
            existing = await find_payment_by_key(session, idempotency_key)
            if existing is None:
                raise RuntimeError("Conflicting payment disappeared")
            if existing.request_hash != request_hash:
                raise IdempotencyConflict
            return existing.id

        if channel_id is not None:
            await create_first_attempt(session, payment, channel_id=channel_id)
        else:
            if routing_strategy is not None:
                payment.routing_decision = {"requested_strategy": routing_strategy}
            await route_payment(
                session,
                payment,
                channels=settings.channels if settings else None,
                strategy=settings.routing_strategy if settings else "cheapest",
                recovery_interval=settings.recovery_interval if settings else 30,
                now=now,
            )
        return payment.id
