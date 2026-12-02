"""Crash an execution process after the synthetic ledger commits its debit."""

import asyncio
import multiprocessing
import os
from contextlib import ExitStack
from uuid import uuid4

import httpx2
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from contracts import ATTEMPT_EVENTS, decode_attempt_result_event
from executor.channel_a import ChannelA
from executor.config import Settings
from executor.db.models import OutboxMessage
from executor.db.session import Database
from executor.demo_channel import DemoSettings, DemoStore, create_app
from executor.execution import run_worker
from executor.publisher import publish_next
from executor.reconciliation import run_reconciliation
from sqlalchemy import select

from .test_demo_channel import ledger
from .test_execution import state
from .test_registration import accept, command

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def worker_process(url, path, accepted, requests, *, hold_reply):
    async def run():
        settings = Settings(
            database_url=url,
            execution_lease_seconds=10,
            execution_database_timeout=1,
            execution_request_timeout=6,
            execution_poll_interval=0.05,
            reconciliation_poll_interval=0.05,
            _env_file=None,
        )
        db = Database(settings)
        app = create_app(DemoSettings(database=path))

        async def count_post(request):
            if request.method == "POST":
                with requests.get_lock():
                    requests.value += 1

        async def after_response(response):
            if hold_reply and response.request.method == "POST":
                response.raise_for_status()
                accepted.set()
                # HTTPX has received the committed reply; execution cannot save it yet.
                await asyncio.Event().wait()

        try:
            async with httpx2.AsyncClient(
                base_url="http://demo",
                transport=httpx2.ASGITransport(app=app),
                event_hooks={"request": [count_post], "response": [after_response]},
            ) as client:
                channel = ChannelA(client, settings.execution_request_timeout)
                stop = asyncio.Event()
                async with asyncio.TaskGroup() as group:
                    group.create_task(run_worker(db, channel, settings, stop))
                    group.create_task(run_reconciliation(db, channel, settings, stop))
        finally:
            await db.close()

    asyncio.run(run())


def stop_process(process):
    if process.is_alive():
        process.kill()
    process.join(timeout=5)
    assert not process.is_alive()


async def test_process_crash_after_debit_recovers_and_replays(executor_database, tmp_path):
    bootstrap = os.getenv("TEST_KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap:
        pytest.fail("Kafka infrastructure fixture was not started")
    db, cmd = executor_database, command()
    path = tmp_path / "channel.sqlite3"
    ctx = multiprocessing.get_context("spawn")
    accepted, requests = ctx.Event(), ctx.Value("i", 0)
    args = (db.engine.url.render_as_string(hide_password=False), path, accepted, requests)
    with ExitStack() as workers:

        def start_worker(hold_reply):
            process = ctx.Process(
                target=worker_process, args=args, kwargs={"hold_reply": hold_reply}
            )
            process.start()
            workers.callback(stop_process, process)
            return process

        await accept(db, cmd)
        first = start_worker(True)
        assert await asyncio.to_thread(accepted.wait, 20), "Channel did not acknowledge the debit"
        assert ledger(path) == (1, cmd.data.amount_minor)
        assert (await state(db, cmd.attempt_id)).state == "in_progress"
        second = start_worker(False)
        stop_process(first)
        assert first.exitcode != 0

        async with asyncio.timeout(30):
            while (attempt := await state(db, cmd.attempt_id)).state != "succeeded":
                assert second.is_alive()
                await asyncio.sleep(0.1)
        assert attempt.state_version == 2
        assert (
            attempt.provider_operation_id
            == DemoStore(path).read(cmd.attempt_id).provider_operation_id
        )
        assert requests.value == 1
        assert ledger(path) == (1, cmd.data.amount_minor)

    async with db.sessions() as session:
        messages = (
            await session.scalars(select(OutboxMessage).order_by(OutboxMessage.state_version))
        ).all()
    assert [m.payload["data"]["outcome"] for m in messages] == ["unknown", "succeeded"]
    assert messages[0].payload["data"]["reason_code"] == "EXECUTION_LEASE_EXPIRED"

    # Lose the Kafka ack for the recovered result, so the outbox must send it again.
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap, group_id="tbpo40-" + uuid4().hex, enable_auto_commit=False
    )
    consumer.assign([TopicPartition(ATTEMPT_EVENTS, i) for i in range(3)])
    async with producer, consumer:
        await consumer.seek_to_end()

        class LostAck:
            async def send_and_wait(self, *args, **kwargs):
                await producer.send_and_wait(*args, **kwargs)
                raise ConnectionError("ack lost")

        assert await publish_next(db, producer, 5)
        with pytest.raises(ConnectionError, match="ack lost"):
            await publish_next(db, LostAck(), 5)
        assert await publish_next(db, producer, 5)
        assert not await publish_next(db, producer, 5)
        received = []
        async with asyncio.timeout(15):
            while len(received) < 3:
                record = await consumer.getone()
                if record.key == str(cmd.payment_id).encode():
                    received.append(decode_attempt_result_event(record.value))
    assert [event.event_id for event in received] == [m.id for m in (*messages, messages[1])]
    assert all(event.attempt_id == cmd.attempt_id for event in received)
    assert received[1] == received[2]
