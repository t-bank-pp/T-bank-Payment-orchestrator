from datetime import datetime
from typing import Any, Final, Literal
from uuid import UUID, uuid4

from contracts import ExecuteAttempt, ExecuteAttemptData
from sqlalchemy.ext.asyncio import AsyncSession

from payment.db.attempts import add_attempt
from payment.db.models import Payment, PaymentAttempt
from payment.db.outbox import add_execute_attempt

FIXED_CHANNEL_ID: Final = "A"
FIRST_ATTEMPT_NUMBER: Final = 1


async def create_first_attempt(
    session: AsyncSession, payment: Payment, *, channel_id: Literal["A", "B", "C"] = "A"
) -> PaymentAttempt:
    return await create_attempt(
        session,
        payment,
        channel_id=channel_id,
        number=FIRST_ATTEMPT_NUMBER,
        decision={"strategy": "fixed", "selected_channel": channel_id},
    )


async def create_attempt(
    session: AsyncSession,
    payment: Payment,
    *,
    channel_id: Literal["A", "B", "C"],
    number: int,
    decision: dict[str, Any],
    attempt_id: UUID | None = None,
    next_recovery_at: datetime | None = None,
) -> PaymentAttempt:
    if payment.id is None:
        await session.flush()

    attempt = await add_attempt(
        session,
        payment_id=payment.id,
        number=number,
        channel_id=channel_id,
        decision=decision,
        attempt_id=attempt_id or uuid4(),
        next_recovery_at=next_recovery_at,
    )
    command = ExecuteAttempt.new(
        payment_id=payment.id,
        attempt_id=attempt.attempt_id,
        data=ExecuteAttemptData.model_validate(
            {
                "channel_id": channel_id,
                "amount_minor": payment.amount_minor,
                "currency": payment.currency,
                "recipient": payment.recipient,
                "demo_behavior": payment.panel_settings[channel_id]["behavior"]
                if payment.panel_settings
                else None,
            }
        ),
    )
    await add_execute_attempt(session, command)
    return attempt
