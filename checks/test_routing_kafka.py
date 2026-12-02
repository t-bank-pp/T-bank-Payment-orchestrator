"""Explicit combined-branch acceptance: requires the Executor TBPO-36 contract.

Run: python -m pytest -q checks/test_routing_kafka.py
The default test suite stays compatible with the older Executor on main.
"""

import asyncio
import os
from uuid import uuid4

import httpx2
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from contracts import ATTEMPT_COMMANDS, ATTEMPT_EVENTS
from executor.channel_a import ChannelA
from executor.channel_b import ChannelB
from executor.config import Settings as ExecutorSettings
from executor.consumer import process_record as receive_command
from executor.demo_channel import DemoSettings, DemoStore, create_app
from executor.demo_extra_channels import ChannelBSettings, create_b_app
from executor.execution import execute_next
from executor.http_channel import ExecutionResult
from executor.publisher import publish_next as publish_result
from executor.reconciliation import reconcile_next
from payment.config import Settings as PaymentSettings
from payment.consumer import process_record as receive_result
from payment.db.models import Payment, PaymentAttempt
from payment.publisher import publish_next as publish_command
from payment.use_cases.create_payment import create_payment
from sqlalchemy import select

from services.executor.tests.conftest import (
    consumer_payment_database as consumer_payment_database,
)
from services.executor.tests.conftest import executor_database as executor_database
from services.executor.tests.test_demo_channel import ledger
from services.executor.tests.test_multichannel_flow import matching

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


@pytest.mark.parametrize("timeout", [False, True])
async def test_real_kafka_routing_with_executor_headers(
    executor_database, consumer_payment_database, tmp_path, timeout
):
    assert "fallback_allowed" in ExecutionResult.__dataclass_fields__, "Apply TBPO-36 first"
    bootstrap = os.getenv("TEST_KAFKA_BOOTSTRAP_SERVERS")
    assert bootstrap, "Set TEST_KAFKA_BOOTSTRAP_SERVERS"
    executor, payment = executor_database, consumer_payment_database
    payment_settings = PaymentSettings(
        database_url=payment.engine.url.render_as_string(hide_password=False), _env_file=None
    )
    executor_settings = ExecutorSettings(
        database_url=executor.engine.url.render_as_string(hide_password=False), _env_file=None
    )
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap, enable_idempotence=True, acks="all")
    consumers = []
    a_path, b_path = tmp_path / "a.sqlite3", tmp_path / "b.sqlite3"
    DemoStore(a_path)
    calls = []

    async def unavailable(request):
        calls.append(request.content)
        return httpx2.Response(503, headers={"X-Operation-Accepted": "false"})

    try:
        for topic in (ATTEMPT_COMMANDS, ATTEMPT_EVENTS):
            consumer = AIOKafkaConsumer(
                bootstrap_servers=bootstrap,
                group_id="tbpo-routing-" + uuid4().hex,
                enable_auto_commit=False,
            )
            consumers.append(consumer)
            consumer.assign([TopicPartition(topic, i) for i in range(3)])
            await consumer.start()
            await consumer.seek_to_end()
        await producer.start()
        async with (
            httpx2.AsyncClient(
                base_url="http://a",
                transport=httpx2.ASGITransport(
                    app=create_app(DemoSettings(database=a_path, delay_seconds=1))
                )
                if timeout
                else httpx2.MockTransport(unavailable),
            ) as a_client,
            httpx2.AsyncClient(
                base_url="http://b",
                transport=httpx2.ASGITransport(app=create_b_app(ChannelBSettings(database=b_path))),
            ) as b_client,
        ):
            adapters = {"A": ChannelA(a_client, 0.05 if timeout else 2), "B": ChannelB(b_client, 2)}
            async with payment.sessions() as session:
                payment_id = await create_payment(
                    session,
                    idempotency_key=uuid4().hex,
                    amount_minor=125000,
                    currency="RUB",
                    recipient="demo-timeout" if timeout else "demo-success",
                )
            key = str(payment_id).encode()
            assert await publish_command(payment, producer, 5)
            command = await matching(consumers[0], key)
            await receive_command(executor, consumers[0], command, executor_settings)
            assert await execute_next(executor, adapters, executor_settings)
            assert await publish_result(executor, producer, 5)
            initial = await matching(consumers[1], key)
            headers = dict(initial.headers)
            assert headers["fallback_allowed"] == (b"false" if timeout else b"true")
            assert int(headers["duration_ms"]) >= 0
            await receive_result(payment, consumers[1], initial, payment_settings)
            if timeout:
                assert ledger(a_path) == (1, 125000)
                assert not await publish_command(payment, producer, 5)
                assert await reconcile_next(executor, adapters, executor_settings)
                assert await publish_result(executor, producer, 5)
                await receive_result(
                    payment, consumers[1], await matching(consumers[1], key), payment_settings
                )
            else:
                assert len(calls) == 3 and len(set(calls)) == 1
                assert ledger(a_path) == (0, 0)
                assert await publish_command(payment, producer, 5)
                await receive_command(
                    executor, consumers[0], await matching(consumers[0], key), executor_settings
                )
                assert await execute_next(executor, adapters, executor_settings)
                assert await publish_result(executor, producer, 5)
                await receive_result(
                    payment, consumers[1], await matching(consumers[1], key), payment_settings
                )
                # A repeated confirmed refusal after success on B must be harmless.
                await receive_result(payment, consumers[1], initial, payment_settings)
            async with payment.sessions() as session:
                assert (await session.get(Payment, payment_id)).status == "succeeded"
                attempts = (
                    await session.scalars(select(PaymentAttempt).order_by(PaymentAttempt.number))
                ).all()
                assert [x.channel_id for x in attempts] == (["A"] if timeout else ["A", "B"])
                assert attempts[0].duration_ms == int(headers["duration_ms"])
            assert ledger(a_path)[1] + ledger(b_path)[1] == 125000
    finally:
        async with asyncio.timeout(10):
            await producer.stop()
            for consumer in consumers:
                await consumer.stop()
