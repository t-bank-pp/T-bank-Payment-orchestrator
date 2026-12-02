import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx2
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from contracts import ATTEMPT_COMMANDS, ATTEMPT_EVENTS
from executor.channel_a import ChannelA
from executor.config import Settings as ExecutorSettings
from executor.consumer import process_record as receive_command
from executor.demo_channel import DemoSettings, create_app
from executor.execution import execute_next
from executor.publisher import publish_next as publish_result
from payment.config import Settings as PaymentSettings
from payment.consumer import process_record as receive_result
from payment.db.models import Payment, PaymentAttempt
from payment.publisher import publish_next as publish_command
from payment.recovery import recover_next
from payment.use_cases.create_payment import create_payment
from sqlalchemy import func, select

from .test_demo_channel import ledger
from .test_multichannel_flow import matching

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


async def test_lost_result_recovered_through_kafka_without_second_channel_call(
    executor_database, consumer_payment_database, tmp_path
):
    bootstrap = os.getenv("TEST_KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap:
        pytest.fail("Kafka infrastructure fixture was not started")
    executor, payment = executor_database, consumer_payment_database
    payment_settings = PaymentSettings(
        database_url=payment.engine.url.render_as_string(hide_password=False), _env_file=None
    )
    executor_settings = ExecutorSettings(
        database_url=executor.engine.url.render_as_string(hide_password=False), _env_file=None
    )
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap, enable_idempotence=True, acks="all")
    consumers = []
    path = tmp_path / "ledger.sqlite3"
    calls = []

    async def count_calls(request):
        if request.method == "POST":
            calls.append(request.url.path)

    try:
        for topic in (ATTEMPT_COMMANDS, ATTEMPT_EVENTS):
            consumer = AIOKafkaConsumer(
                bootstrap_servers=bootstrap,
                group_id="tbpo41-" + uuid4().hex,
                enable_auto_commit=False,
            )
            consumers.append(consumer)
            consumer.assign([TopicPartition(topic, i) for i in range(3)])
            await consumer.start()
            await consumer.seek_to_end()
        await producer.start()
        async with httpx2.AsyncClient(
            base_url="http://demo",
            transport=httpx2.ASGITransport(app=create_app(DemoSettings(database=path))),
            event_hooks={"request": [count_calls]},
        ) as client:
            channel = ChannelA(client, 1)
            async with payment.sessions() as session:
                payment_id = await create_payment(
                    session,
                    idempotency_key=uuid4().hex,
                    amount_minor=125000,
                    currency="RUB",
                    recipient="demo-success",
                )
            key = str(payment_id).encode()
            assert await publish_command(payment, producer, 5)
            original_command = await matching(consumers[0], key)
            await receive_command(executor, consumers[0], original_command, executor_settings)
            assert await execute_next(executor, channel, executor_settings)
            assert await publish_result(executor, producer, 5)
            lost_result = await matching(consumers[1], key)
            # Model a result no longer available from the committed consumer position.
            await consumers[1].commit(
                {TopicPartition(lost_result.topic, lost_result.partition): lost_result.offset + 1}
            )
            async with payment.sessions() as session:
                assert (await session.get(Payment, payment_id)).status == "in_progress"
            assert await recover_next(
                payment, payment_settings, now=datetime.now(UTC) + timedelta(seconds=31)
            )
            assert await publish_command(payment, producer, 5)
            replay_command = await matching(consumers[0], key)
            assert replay_command.value == original_command.value
            await receive_command(executor, consumers[0], replay_command, executor_settings)
            assert not await execute_next(executor, channel, executor_settings)
            assert await publish_result(executor, producer, 5)
            replay_result = await matching(consumers[1], key)
            assert replay_result.value == lost_result.value
            assert replay_result.headers == lost_result.headers
            await receive_result(payment, consumers[1], replay_result, payment_settings)
            async with payment.sessions() as session:
                assert (await session.get(Payment, payment_id)).status == "succeeded"
                assert await session.scalar(select(func.count()).select_from(PaymentAttempt)) == 1
            assert calls == ["/attempts"]
            assert ledger(path) == (1, 125000)
    finally:
        async with asyncio.timeout(10):
            await producer.stop()
            for consumer in consumers:
                await consumer.stop()
