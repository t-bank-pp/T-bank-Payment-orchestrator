"""Runtime settings and ledger reads for the local synthetic payment stand."""

import asyncio
from typing import Annotated
from uuid import UUID

import httpx2
from contracts.commands import DemoBehavior
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from payment.api.payments import post_payment
from payment.api.schemas import CreatePaymentRequest, CreatePaymentResponse
from payment.config import Settings
from payment.db.models import PanelSettingsRow, Payment
from payment.db.queries import find_payment_with_attempts
from payment.db.session import get_session

router = APIRouter(prefix="/panel/api", include_in_schema=False)
Session = Annotated[AsyncSession, Depends(get_session)]


class ChannelControl(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fee_minor: int = Field(strict=True, ge=0, le=1_000_000)
    fee_bps: int = Field(strict=True, ge=0, le=10000)
    behavior: DemoBehavior


class StandSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    A: ChannelControl
    B: ChannelControl
    C: ChannelControl


@router.get("/settings")
async def read_settings(request: Request, session: Session) -> StandSettings:
    row = await session.get(PanelSettingsRow, 1)
    if row:
        return StandSettings.model_validate(row.channels)
    settings: Settings = request.app.state.settings
    return StandSettings.model_validate(
        {
            name: {"fee_minor": policy.fee_minor, "fee_bps": policy.fee_bps, "behavior": "approve"}
            for name, policy in settings.channels.items()
        }
    )


@router.put("/settings")
async def save_settings(body: StandSettings, session: Session) -> StandSettings:
    channels = body.model_dump()
    async with session.begin():
        await session.execute(
            insert(PanelSettingsRow)
            .values(id=1, channels=channels)
            .on_conflict_do_update(index_elements=["id"], set_={"channels": channels})
        )
    return body


@router.post("/payments/{payment_id}/repeat", status_code=202)
async def repeat_payment(
    payment_id: UUID, request: Request, session: Session
) -> CreatePaymentResponse:
    async with session.begin():
        item = await session.get(Payment, payment_id)
        if item is None:
            raise HTTPException(404, "Платёж не найден")
        key = item.idempotency_key
        body = CreatePaymentRequest(
            amount_minor=item.amount_minor,
            currency="RUB",
            recipient=item.recipient,
            routing_strategy=(item.routing_decision or {}).get("requested_strategy"),
        )
    response = await post_payment(request, body, key, session)
    if not isinstance(response, CreatePaymentResponse):
        raise HTTPException(409, "Не удалось повторить платёж с исходным ключом")
    return response


class LedgerEntry(BaseModel):
    attempt_id: UUID
    channel_id: str
    charged_amount_minor: int | None


class LedgerReply(BaseModel):
    charged_amount_minor: int = Field(strict=True, ge=0)


@router.get("/payments/{payment_id}/ledger")
async def payment_ledger(payment_id: UUID, request: Request, session: Session) -> list[LedgerEntry]:
    result = await find_payment_with_attempts(session, payment_id)
    if result is None:
        raise HTTPException(404, "Платёж не найден")
    settings: Settings = request.app.state.settings
    async with httpx2.AsyncClient(timeout=2, trust_env=False) as client:

        async def entry(channel: str, attempt_id: UUID) -> LedgerEntry:
            amount = None
            base = settings.panel_channel_urls.get(channel)
            if base:
                try:
                    resp = await client.get(f"{base.rstrip('/')}/ledger/{attempt_id}")
                    resp.raise_for_status()
                    amount = LedgerReply.model_validate_json(resp.content).charged_amount_minor
                except (httpx2.HTTPError, ValueError):
                    pass
            return LedgerEntry(
                attempt_id=attempt_id, channel_id=channel, charged_amount_minor=amount
            )

        return list(await asyncio.gather(*(entry(a.channel_id, a.attempt_id) for a in result[1])))
