import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from payment.consumer import store_record
from payment.db.models import ChannelHealth
from payment_test_support import api_client
from sqlalchemy import select, update
from test_routing_storage import commands, config, create, result_record

pytestmark = pytest.mark.integration


async def test_healthy_post_does_not_wait_for_channel_statistics_writer(migrated_database):
    db = migrated_database
    async with db.sessions() as writer, writer.begin():
        await writer.scalars(select(ChannelHealth).with_for_update())
        async with api_client(config(db)) as client:
            # The writer has not changed availability. Healthy requests need no probe lease.
            async with asyncio.timeout(1):
                response = await client.post(
                    "/payments",
                    headers={"Idempotency-Key": uuid4().hex},
                    json={"amount_minor": 10000, "currency": "RUB", "recipient": "demo"},
                )
            assert response.status_code == 202


async def test_busy_expired_probe_does_not_block_an_available_alternative(migrated_database):
    db = migrated_database
    async with db.sessions() as session, session.begin():
        await session.execute(
            update(ChannelHealth)
            .where(ChannelHealth.channel_id == "A")
            .values(opened_until=datetime.now(UTC) - timedelta(seconds=1))
        )
    async with db.sessions() as probe, probe.begin():
        await probe.scalar(
            select(ChannelHealth).where(ChannelHealth.channel_id == "A").with_for_update()
        )
        async with asyncio.timeout(1):
            payment_id = await create(db)
        assert (await commands(db, payment_id))[0].data.channel_id == "B"


async def test_result_on_b_does_not_lock_channel_a(migrated_database):
    db = migrated_database
    settings = config(db)
    settings.channels["A"] = settings.channels["A"].model_copy(update={"enabled": False})
    payment_id = await create(db, settings)
    command = (await commands(db, payment_id))[0]
    assert command.data.channel_id == "B"
    async with db.sessions() as writer, writer.begin():
        await writer.scalar(
            select(ChannelHealth).where(ChannelHealth.channel_id == "A").with_for_update()
        )
        async with asyncio.timeout(1):
            assert (
                await store_record(db, result_record(command, "succeeded", "DEMO_SUCCESS", ()))
                == "accepted"
            )
