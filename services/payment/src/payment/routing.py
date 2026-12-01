"""Deterministic routing policies shared by live requests and the comparison runner."""

import math
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

ChannelId = Literal["A", "B", "C"]
Strategy = Literal["cheapest", "weighted"]
WEIGHTS = {"cost": 0.3, "latency": 0.2, "failure": 0.5}


class ChannelPolicy(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    enabled: bool = True
    min_amount_minor: int = Field(default=1, ge=1)
    max_amount_minor: int = Field(default=9223372036854775807, ge=1, le=9223372036854775807)
    fee_minor: int = Field(default=0, ge=0)
    fee_bps: int = Field(default=0, ge=0, le=10000)
    default_latency_ms: int = Field(default=100, ge=0)

    @model_validator(mode="after")
    def valid_range(self) -> "ChannelPolicy":
        if self.min_amount_minor > self.max_amount_minor:
            raise ValueError("min_amount_minor must not exceed max_amount_minor")
        return self

    def cost(self, amount_minor: int) -> int:
        return self.fee_minor + (amount_minor * self.fee_bps + 9999) // 10000


def default_channels() -> dict[ChannelId, ChannelPolicy]:
    return {
        "A": ChannelPolicy(fee_minor=10, fee_bps=100, default_latency_ms=100),
        "B": ChannelPolicy(fee_minor=20, fee_bps=150, default_latency_ms=200),
        "C": ChannelPolicy(fee_minor=30, fee_bps=200, default_latency_ms=300),
    }


@dataclass(frozen=True)
class Observation:
    succeeded: bool
    technical_failure: bool
    duration_ms: int | None


@dataclass(frozen=True)
class ChannelMetrics:
    count: int
    successes: int
    p95_ms: int | None


def p95(values: list[int], default: int) -> int:
    return sorted(values)[math.ceil(len(values) * 0.95) - 1] if values else default


def should_open(history: list[Observation]) -> bool:
    """History is newest first; refinements replace an observation in place."""
    return (len(history) >= 5 and all(x.technical_failure for x in history[:5])) or (
        len(history) >= 20 and sum(x.technical_failure for x in history[:20]) > 10
    )


def choose_route(
    amount_minor: int,
    channels: dict[ChannelId, ChannelPolicy],
    *,
    strategy: Strategy = "cheapest",
    tried: set[str] | None = None,
    unavailable: dict[str, str] | None = None,
    metrics: dict[str, list[Observation]] | None = None,
    summaries: dict[str, ChannelMetrics] | None = None,
) -> dict[str, Any]:
    candidates: dict[str, Any] = {}
    eligible: list[str] = []
    for channel_id, policy in sorted(channels.items()):
        name: str = channel_id
        reasons = []
        if name in (tried or set()):
            reasons.append("already_tried")
        if not policy.enabled:
            reasons.append("disabled")
        if not policy.min_amount_minor <= amount_minor <= policy.max_amount_minor:
            reasons.append("amount_out_of_range")
        if name in (unavailable or {}):
            reasons.append((unavailable or {})[name])
        candidates[name] = {
            "excluded": reasons,
            "cost_minor": policy.cost(amount_minor),
            "policy": policy.model_dump(),
        }
        if strategy == "weighted":
            history = (metrics or {}).get(name, [])
            summary = (summaries or {}).get(
                name,
                ChannelMetrics(
                    len(history),
                    sum(x.succeeded for x in history),
                    p95(
                        [x.duration_ms for x in history if x.duration_ms is not None],
                        policy.default_latency_ms,
                    ),
                ),
            )
            count, successes = summary.count, summary.successes
            candidates[name].update(
                {
                    "sample_size": count,
                    "success_rate": successes / count if count else None,
                    "scoring_success_rate": successes / count if count >= 20 else 0.9,
                    "p95_ms": summary.p95_ms
                    if summary.p95_ms is not None
                    else policy.default_latency_ms,
                }
            )
        if not reasons:
            eligible.append(name)
    if strategy == "weighted":
        # Normalize over eligible alternatives only. Equal values carry no preference.
        for field in ("cost_minor", "p95_ms"):
            low = min((candidates[x][field] for x in eligible), default=0)
            high = max((candidates[x][field] for x in eligible), default=0)
            for name in eligible:
                candidates[name]["normalized_" + field] = (
                    (candidates[name][field] - low) / (high - low) if high > low else 0.0
                )
        for name in eligible:
            item = candidates[name]
            item["score"] = (
                WEIGHTS["cost"] * item["normalized_cost_minor"]
                + WEIGHTS["latency"] * item["normalized_p95_ms"]
                + WEIGHTS["failure"] * (1 - item["scoring_success_rate"])
            )
    selected = min(
        eligible,
        key=lambda name: (
            candidates[name]["cost_minor" if strategy == "cheapest" else "score"],
            name,
        ),
        default=None,
    )
    return {
        "schema_version": 1,
        "strategy": strategy,
        "selected_channel": selected,
        "weights": WEIGHTS if strategy == "weighted" else None,
        "metrics_window_seconds": 300 if strategy == "weighted" else None,
        "candidates": candidates,
    }
