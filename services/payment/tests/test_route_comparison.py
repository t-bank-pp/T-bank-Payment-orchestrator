import pytest
from payment.compare_routes import compare, generate


def test_seed_controls_full_flow_and_channel_responses():
    first = generate(123, 80)
    assert first == generate(123, 80)
    assert first != generate(124, 80)
    assert all(row["responses"]["A"]["outcome"] == "technical_failure" for row in first[60:80])


@pytest.mark.integration
async def test_real_payment_comparison_reproduces_from_clean_state(migrated_database):
    url = migrated_database.engine.url.render_as_string(hide_password=False)
    first = await compare(url, 20261201, 30)
    second = await compare(url, 20261201, 30)
    assert first == second
    assert first["input_sha256"]
    assert {row["strategy"] for row in first["results"]} == {"cheapest", "weighted"}
    example = first["example"]
    assert example["cheapest"]["index"] == example["weighted"]["index"]
    assert (
        example["cheapest"]["attempts"][0]["channel"]
        != example["weighted"]["attempts"][0]["channel"]
    )
