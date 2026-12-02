import asyncio
import errno
import socket

import httpx2
import pytest
from executor.channel_a import ChannelA
from executor.channel_b import ChannelB
from executor.channel_c import ChannelC
from executor.demo_channel import DemoSettings, create_app
from executor.demo_extra_channels import ChannelCSettings, create_b_app, create_c_app
from executor.http_channel import connection_refused

from .test_demo_channel import ledger
from .test_extra_channels import extra_command


@pytest.mark.parametrize(
    "channel,adapter,factory,settings",
    [
        ("A", ChannelA, create_app, DemoSettings),
        ("B", ChannelB, create_b_app, DemoSettings),
        ("C", ChannelC, create_c_app, ChannelCSettings),
    ],
)
async def test_pre_acceptance_503_retries_same_request_before_fallback(
    tmp_path, monkeypatch, channel, adapter, factory, settings
):
    delays, requests = [], []
    path = tmp_path / "ledger.sqlite3"

    async def sleep(delay):
        delays.append(delay)

    async def record(request):
        requests.append((request.content, request.headers.raw))

    monkeypatch.setattr("executor.http_channel.asyncio.sleep", sleep)
    transport = httpx2.ASGITransport(app=factory(settings(database=path)))
    async with httpx2.AsyncClient(
        base_url="http://demo", transport=transport, event_hooks={"request": [record]}
    ) as client:
        result = await adapter(client, 2).execute(extra_command(channel, "demo-unavailable"))
    assert result.outcome == "failed" and result.fallback_allowed
    assert len(requests) == 3 and requests.count(requests[0]) == 3
    assert len(delays) == 2 and 0.1 <= delays[0] <= 0.15 and 0.2 <= delays[1] <= 0.25
    assert ledger(path) == (0, 0)


@pytest.mark.parametrize(
    "failure,count,outcome,fallback",
    [
        ("refused", 3, "failed", True),
        ("503", 1, "unknown", False),
        ("timeout", 1, "unknown", False),
        ("declined", 1, "failed", False),
    ],
)
async def test_only_confirmed_pre_acceptance_is_retried(failure, count, outcome, fallback):
    calls = 0
    cmd = extra_command("A")

    def handler(request):
        nonlocal calls
        calls += 1
        if failure == "refused":
            raise httpx2.ConnectError("connect") from ConnectionRefusedError(errno.ECONNREFUSED, "")
        if failure == "timeout":
            raise httpx2.ReadTimeout("late")
        if failure == "503":
            return httpx2.Response(503)
        return httpx2.Response(
            200,
            json={
                "attempt_id": str(cmd.attempt_id),
                "outcome": "failed",
                "reason_code": "DECLINED",
                "provider_operation_id": "1",
            },
        )

    async with httpx2.AsyncClient(
        base_url="http://demo", transport=httpx2.MockTransport(handler)
    ) as client:
        result = await ChannelA(client, 2).execute(cmd)
    assert (calls, result.outcome, result.fallback_allowed) == (count, outcome, fallback)


async def test_concurrency_is_limited_independently_per_channel():
    entered, release = asyncio.Event(), asyncio.Event()
    active = peak = 0

    async def handler(request):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 2:
            entered.set()
        await release.wait()
        active -= 1
        return httpx2.Response(409)

    async with httpx2.AsyncClient(
        base_url="http://demo", transport=httpx2.MockTransport(handler)
    ) as client:
        channel_a, channel_b = ChannelA(client, 2, 1), ChannelB(client, 2, 1)
        async with asyncio.TaskGroup() as group:
            for adapter in (channel_a, channel_a, channel_b, channel_b):
                group.create_task(
                    adapter.execute(extra_command("A" if adapter is channel_a else "B"))
                )
            await asyncio.wait_for(entered.wait(), 1)
            assert active == 2
            release.set()
    assert peak == 2


async def test_real_transport_preserves_connection_refusal():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    # A bound non-listening socket times out on macOS; a closed local port refuses.
    async with httpx2.AsyncClient(trust_env=False, timeout=1) as client:
        with pytest.raises(httpx2.ConnectError) as failure:
            await client.get(f"http://127.0.0.1:{port}")
    assert connection_refused(failure.value)
