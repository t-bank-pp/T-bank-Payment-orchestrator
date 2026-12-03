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
        assert detail_url in listing.text
        detail = await client.get(detail_url)
        assert detail.status_code == 200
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


async def test_stand_settings_only_affect_new_payments(migrated_database):
    db = migrated_database
    async with api_client(config(db)) as client:
        settings_url = "/panel/api/settings"
        controls = (await client.get(settings_url)).json()
        controls["A"].update(fee_minor=1, fee_bps=0, behavior="reject")
        controls["B"].update(fee_minor=2, fee_bps=0)
        assert (await client.put(settings_url, json=controls)).status_code == 200
        payload = {"amount_minor": 10000, "currency": "RUB", "recipient": "stand-test"}
        resp = await client.post("/payments", json=payload, headers={"Idempotency-Key": "original"})
        pid = resp.json()["payment_id"]
        first = (await commands(db, pid))[0]
        assert (first.data.channel_id, first.data.demo_behavior) == ("A", "reject")

        controls["A"].update(fee_minor=10, behavior="approve")
        controls["B"].update(fee_minor=20, behavior="delay")
        assert (await client.put(settings_url, json=controls)).status_code == 200
        await store_record(db, result_record(first))
        second = (await commands(db, pid))[1]
        assert (second.data.channel_id, second.data.demo_behavior) == ("B", "approve")
        replay = await client.post(f"/panel/api/payments/{pid}/repeat")
        assert replay.status_code == 202 and replay.json()["payment_id"] == pid
        saved = (await client.get(f"/payments/{pid}")).json()
        assert saved["attempts"][1]["decision"]["candidates"]["B"]["cost_minor"] == 2
        new = await client.post("/payments", json=payload, headers={"Idempotency-Key": "next"})
        new_data = (await client.get("/payments/" + new.json()["payment_id"])).json()
        assert new_data["attempts"][0]["decision"]["candidates"]["A"]["cost_minor"] == 10


async def test_selected_strategy_survives_fallback_and_feeds_channel_dashboard(migrated_database):
    db = migrated_database
    async with api_client(config(db)) as client:
        url = "/panel/payments/channels"
        empty = await client.get(url)
        assert empty.status_code == 200 and empty.text.count("Попыток: 0") == 3
        body = {
            "amount_minor": 125000,
            "currency": "RUB",
            "recipient": "demo",
            "routing_strategy": "weighted",
        }
        headers = {"Idempotency-Key": "weighted-payment"}
        created = await client.post("/payments", json=body, headers=headers)
        assert created.status_code == 202
        pid = created.json()["payment_id"]
        await store_record(db, result_record((await commands(db, pid))[0]))
        attempts = (await client.get(f"/payments/{pid}")).json()["attempts"]
        assert [a["decision"]["strategy"] for a in attempts] == ["weighted", "weighted"]
        replay = await client.post(f"/panel/api/payments/{pid}/repeat")
        assert replay.status_code == 202 and replay.json()["payment_id"] == pid
        changed = await client.post(
            "/payments", json={**body, "routing_strategy": "cheapest"}, headers=headers
        )
        assert changed.status_code == 409
        stats = await client.get(url)
        assert stats.status_code == 200 and "Попыток: 1" in stats.text
        assert "137 мс" in stats.text and "стартовая оценка" in stats.text
