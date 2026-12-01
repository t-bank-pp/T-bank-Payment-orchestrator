from payment.result_metadata import parse_metadata
from payment.routing import ChannelMetrics, ChannelPolicy, Observation, choose_route, should_open


def policies():
    return {
        name: ChannelPolicy(fee_minor=cost) for name, cost in zip(("A", "B", "C"), (10, 20, 30))
    }


def test_amount_availability_prior_attempts_and_ties():
    channels = policies()
    channels["A"] = ChannelPolicy(fee_minor=1, max_amount_minor=100000)
    decision = choose_route(125000, channels)
    assert decision["selected_channel"] == "B"
    assert decision["candidates"]["A"]["excluded"] == ["amount_out_of_range"]
    channels["A"] = ChannelPolicy(fee_minor=20)
    assert choose_route(50000, channels)["selected_channel"] == "A"
    assert choose_route(50000, channels, tried={"A"})["selected_channel"] == "B"
    assert (
        choose_route(50000, channels, unavailable={x: "circuit_open" for x in channels})[
            "selected_channel"
        ]
        is None
    )


def test_weighted_uses_five_minute_metrics_and_minimum_sample():
    channels = policies()
    summaries = {
        "A": ChannelMetrics(20, 10, 1000),
        "B": ChannelMetrics(20, 20, 10),
        "C": ChannelMetrics(20, 20, 10),
    }
    assert choose_route(50000, channels, summaries=summaries)["selected_channel"] == "A"
    weighted = choose_route(50000, channels, strategy="weighted", summaries=summaries)
    assert weighted["selected_channel"] == "B"
    assert weighted["weights"] == {"cost": 0.3, "latency": 0.2, "failure": 0.5}
    assert weighted["candidates"]["B"]["score"] == 0.15
    cold = choose_route(
        1, channels, strategy="weighted", summaries={"A": ChannelMetrics(19, 0, None)}
    )
    assert cold["candidates"]["A"]["scoring_success_rate"] == 0.9


def test_exact_breaker_thresholds_and_payer_declines():
    fail = Observation(False, True, 10)
    success = Observation(True, False, 10)
    decline = Observation(False, False, 10)
    assert not should_open([fail] * 4)
    assert should_open([fail] * 5)
    assert not should_open([fail, success] * 10)
    assert should_open([fail, success] * 9 + [fail] * 2)
    assert not should_open([decline] * 20)


def test_optional_headers_are_conservative_and_bounded():
    assert not parse_metadata(()).fallback_allowed
    for raw in (b"True", b"1", b"false", None):
        assert not parse_metadata((("fallback_allowed", raw),)).fallback_allowed
    assert not parse_metadata(
        (("fallback_allowed", b"true"), ("fallback_allowed", b"false"))
    ).fallback_allowed
    assert parse_metadata((("fallback_allowed", b"true"),)).fallback_allowed
    for raw in (b"-1", b"+1", b"1.0", b"", b"9" * 10000, b"9223372036854775808", b"\xff"):
        assert parse_metadata((("duration_ms", raw),)).duration_ms is None
    assert parse_metadata((("duration_ms", b"137"),)).duration_ms == 137
