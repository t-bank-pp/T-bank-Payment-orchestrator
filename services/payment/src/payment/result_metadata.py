"""Optional v1-compatible Kafka headers. Ambiguous values never permit fallback."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ResultMetadata:
    fallback_allowed: bool = False
    duration_ms: int | None = None

    def as_dict(self) -> dict[str, Any]:
        if not self.fallback_allowed and self.duration_ms is None:
            return {}
        return {"fallback_allowed": self.fallback_allowed, "duration_ms": self.duration_ms}


def parse_metadata(headers: Sequence[tuple[str, bytes | None]]) -> ResultMetadata:
    permissions = [value for key, value in headers if key == "fallback_allowed"]
    durations = [value for key, value in headers if key == "duration_ms"]
    duration = None
    if durations and len(set(durations)) == 1:
        raw = durations[0]
        if raw is not None and 1 <= len(raw) <= 19 and all(48 <= x <= 57 for x in raw):
            value = int(raw)
            if value <= 9223372036854775807:
                duration = value
    return ResultMetadata(bool(permissions) and all(x == b"true" for x in permissions), duration)


def confirmed_technical_failure(
    outcome: str, reason_code: str | None, metadata: ResultMetadata
) -> bool:
    return (
        outcome == "failed"
        and metadata.fallback_allowed
        and reason_code in {"CHANNEL_CONNECTION_REFUSED", "CHANNEL_NOT_ACCEPTED"}
    )
