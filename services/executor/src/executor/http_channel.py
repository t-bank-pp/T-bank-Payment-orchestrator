import asyncio
import random
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Literal

import httpx2
from contracts import ExecuteAttempt
from pydantic import ValidationError


@dataclass(frozen=True)
class ExecutionResult:
    outcome: Literal["succeeded", "failed", "unknown"]
    reason_code: str
    provider_operation_id: str | None = None
    payload: dict[str, Any] | None = None
    fallback_allowed: bool = False


PRE_ACCEPTANCE_HEADER = "X-Operation-Accepted"


def connection_refused(exc: BaseException) -> bool:
    while True:
        if isinstance(exc, BaseExceptionGroup):
            return all(connection_refused(cause) for cause in exc.exceptions)
        if isinstance(exc, ConnectionRefusedError):
            return True
        cause = exc.__cause__ or exc.__context__
        if cause is None:
            return False
        exc = cause


class HttpChannel(ABC):
    def __init__(self, client: httpx2.AsyncClient, timeout: float, max_concurrent: int = 4):
        self.client, self.timeout = client, timeout
        self.slots = asyncio.Semaphore(max_concurrent)

    async def _request(
        self,
        command: ExecuteAttempt,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> ExecutionResult:
        if method == "POST" and command.data.demo_behavior is not None:
            headers = {**(headers or {}), "X-Demo-Behavior": command.data.demo_behavior}
        try:
            async with asyncio.timeout(self.timeout):
                delays = iter((0.1, 0.2))
                while True:
                    try:
                        async with self.slots:
                            response = await self.client.request(
                                method, path, json=body, headers=headers, timeout=self.timeout
                            )
                    except httpx2.ConnectError as exc:
                        if method != "POST" or not connection_refused(exc):
                            raise
                        reason = "CHANNEL_CONNECTION_REFUSED"
                    else:
                        if not (
                            method == "POST"
                            and response.status_code == 503
                            and response.headers.get(PRE_ACCEPTANCE_HEADER) == "false"
                        ):
                            return self._read_reply(command, response)
                        reason = "CHANNEL_NOT_ACCEPTED"
                    delay = next(delays, None)
                    if delay is None:
                        return ExecutionResult("failed", reason, fallback_allowed=True)
                    await asyncio.sleep(delay + random.uniform(0, 0.05))
        except (TimeoutError, httpx2.TimeoutException):
            return ExecutionResult("unknown", "CHANNEL_TIMEOUT")
        except httpx2.RequestError:
            return ExecutionResult("unknown", "CHANNEL_UNAVAILABLE")
        except ValidationError:
            return ExecutionResult("unknown", "CHANNEL_RESPONSE_INVALID")

    @abstractmethod
    def _read_reply(
        self, command: ExecuteAttempt, response: httpx2.Response
    ) -> ExecutionResult: ...
