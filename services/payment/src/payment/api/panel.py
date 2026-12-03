from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from payment.api.schemas import PaymentStatus
from payment.db.models import Payment
from payment.db.queries import find_payment_with_attempts
from payment.db.session import get_session
from payment.routing import choose_route
from payment.use_cases.route_payment import channel_metrics

router = APIRouter(prefix="/panel/payments", include_in_schema=False)
templates = Jinja2Templates(directory=Path(__file__).resolve().parents[1] / "templates")
PAGE_SIZE = 50
STATUS = {
    "routing": "Выбор канала",
    "in_progress": "В обработке",
    "pending": "Ожидает",
    "succeeded": "Успешно",
    "failed": "Отказ",
    "needs_review": "Требует сверки",
}
LABELS = {
    **STATUS,
    "unknown": "Исход неизвестен",
    "initial": "Первичный выбор канала",
    "confirmed_technical_failure": "Предыдущий канал подтвердил технический отказ",
    "waiting_for_route": "Повторный выбор после ожидания доступного канала",
    "already_tried": "Уже использован для этого платежа",
    "disabled": "Отключён",
    "amount_out_of_range": "Сумма вне лимитов канала",
    "circuit_open": "Временно исключён из-за отказов",
    "probe_in_flight": "Пробная попытка уже выполняется",
    "cheapest": "Минимальная комиссия",
    "weighted": "Минимальная взвешенная оценка",
    "fixed": "Фиксированный канал",
    "CHANNEL_CONNECTION_REFUSED": "Соединение отклонено",
    "CHANNEL_NOT_ACCEPTED": "Канал не принял операцию",
    "CHANNEL_TIMEOUT": "Время ожидания ответа истекло",
    "DEMO_DECLINED": "Отказ плательщика",
    "DEMO_APPROVED": "Операция подтверждена",
}
templates.env.globals.update(statuses=STATUS, labels=LABELS)


def money(minor: int) -> str:
    whole, fraction = divmod(minor, 100)
    return f"{whole:,}".replace(",", " ") + f",{fraction:02d}"


templates.env.filters["money"] = money
Session = Annotated[AsyncSession, Depends(get_session)]


@router.get("", response_class=HTMLResponse)
async def panel_payments(
    request: Request,
    session: Session,
    status: PaymentStatus | None = None,
    page: Annotated[int, Query(ge=1, le=2147483647)] = 1,
) -> HTMLResponse:
    query = select(
        Payment.id,
        Payment.amount_minor,
        Payment.currency,
        Payment.recipient,
        Payment.created_at,
        Payment.status,
    )
    if status is not None:
        query = query.where(Payment.status == status)
    rows = (
        await session.execute(
            query.order_by(Payment.created_at.desc(), Payment.id.desc())
            .offset((page - 1) * PAGE_SIZE)
            .limit(PAGE_SIZE + 1)
        )
    ).all()
    return templates.TemplateResponse(
        request=request,
        name="payments.html",
        context={
            "payments": rows[:PAGE_SIZE],
            "rule": "Фиксированный канал"
            if request.app.state.settings.fixed_channel_id
            else {"cheapest": "По комиссии", "weighted": "По взвешенной оценке"}[
                request.app.state.settings.routing_strategy
            ],
            "status": status,
            "page": page,
            "has_next": len(rows) > PAGE_SIZE,
        },
    )


@router.get("/channels", response_class=HTMLResponse)
async def channel_dashboard(request: Request, session: Session) -> HTMLResponse:
    now = datetime.now(UTC)
    metrics = await channel_metrics(session, now)
    policies = request.app.state.settings.channels
    candidates = choose_route(1, policies, strategy="weighted", summaries=metrics)["candidates"]
    return templates.TemplateResponse(
        request=request,
        name="channels.html",
        context={"metrics": metrics, "candidates": candidates, "now": now},
    )


@router.get("/{payment_id}", response_class=HTMLResponse)
async def panel_payment(request: Request, payment_id: UUID, session: Session) -> HTMLResponse:
    result = await find_payment_with_attempts(session, payment_id)
    payment, attempts = result if result else (None, [])
    return templates.TemplateResponse(
        request=request,
        name="payment.html",
        context={"payment": payment, "attempts": attempts},
        status_code=200 if result else 404,
    )
