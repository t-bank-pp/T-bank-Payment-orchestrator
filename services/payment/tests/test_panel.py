from pathlib import Path
from uuid import uuid4

import pytest
from payment.consumer import store_record
from payment.db.models import Payment, PaymentAttempt
from payment_test_support import api_client, payment_values
from test_routing_storage import commands, config, create, result_record

pytestmark = pytest.mark.integration


async def test_panel_shows_recorded_fallback_and_filters_payments(migrated_database):
    db = migrated_database
    payment_id = await create(db)
    first = (await commands(db, payment_id))[0]
    await store_record(db, result_record(first))
    second = (await commands(db, payment_id))[1]
    await store_record(db, result_record(second, "succeeded", "DEMO_APPROVED", ()))

    async with api_client(config(db)) as client:
        listing = await client.get("/panel/payments?status=succeeded")
        assert listing.status_code == 200
        detail_url = f"/panel/payments/{payment_id}"
        Path("reports").mkdir(exist_ok=True)
        Path("reports/panel-list.html").write_text(listing.text)
        assert detail_url in listing.text
        detail = await client.get(detail_url)
        assert detail.status_code == 200
        Path("reports").mkdir(exist_ok=True)
        Path("reports/panel-fallback.html").write_text(detail.text)
        assert detail.text.index("Попытка 1 · Канал A") < detail.text.index("Попытка 2 · Канал B")
        for label in (
            "1 250,00 RUB",
            "Успешно",
            "Минимальная комиссия",
            "CHANNEL_NOT_ACCEPTED",
            "Предыдущий канал подтвердил технический отказ",
            "Уже использован для этого платежа",
            "DEMO_APPROVED",
        ):
            assert label in detail.text
        empty = await client.get("/panel/payments?status=failed")
        assert detail_url not in empty.text and "Платежей не найдено" in empty.text


async def test_panel_handles_legacy_payment_and_missing_id(migrated_database):
    db = migrated_database
    payment = Payment(**payment_values(recipient="<b>Получатель</b>"))
    async with db.sessions() as session, session.begin():
        session.add(payment)
        session.add(PaymentAttempt(payment_id=payment.id, number=1, channel_id="A", decision={}))
    async with api_client(config(db)) as client:
        detail = await client.get(f"/panel/payments/{payment.id}")
        assert detail.status_code == 200
        Path("reports").mkdir(exist_ok=True)
        Path("reports/panel-legacy.html").write_text(detail.text)
        assert "Снимок решения не сохранён" in detail.text
        assert "&lt;b&gt;Получатель&lt;/b&gt;" in detail.text
        assert "Ожидается ответ" in detail.text
        missing = await client.get(f"/panel/payments/{uuid4()}")
        assert missing.status_code == 404 and "Платёж не найден" in missing.text


async def test_panel_explains_weighted_route_and_no_eligible_channel(migrated_database):
    db = migrated_database
    settings = config(db, routing_strategy="weighted")
    chosen = await create(db, settings)
    settings.channels = {
        key: policy.model_copy(update={"enabled": False})
        for key, policy in settings.channels.items()
    }
    waiting = await create(db, settings)
    async with api_client(settings) as client:
        first = await client.get(f"/panel/payments/{chosen}")
        assert first.status_code == 200
        assert "Минимальная взвешенная оценка" in first.text and "Выбран канал A" in first.text
        second = await client.get(f"/panel/payments/{waiting}")
        assert second.status_code == 200
        assert "Нет доступного канала" in second.text and second.text.count("Отключён") == 3
        assert "Попыток пока нет" in second.text
