from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import httpx2
from payment.config import Settings
from payment.main import create_app


@asynccontextmanager
async def api_client(
    settings: Settings, *, raise_app_exceptions: bool = True
) -> AsyncIterator[httpx2.AsyncClient]:
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=app, raise_app_exceptions=raise_app_exceptions),
            base_url="http://test",
        ) as client:
            yield client


def payment_values(**overrides: Any) -> dict[str, Any]:
    return {
        "id": uuid4(),
        "idempotency_key": uuid4().hex,
        "request_hash": "0" * 64,
        "amount_minor": 125000,
        "currency": "RUB",
        "recipient": "merchant-demo-001",
        **overrides,
    }
