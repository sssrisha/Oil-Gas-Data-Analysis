from __future__ import annotations

import pytest

from src.analytics.nl_query_translator import translate_natural_language


@pytest.mark.parametrize(
    ("prompt", "expected_view", "expected_fragment"),
    [
        ("most production in Iraq", "gog_fields_map", "LOWER(country_area) = 'iraq'"),
        ("top oil fields in Saudi Arabia", "gog_fields_map", "oil_million_bbl_per_y"),
        ("highest gas production by country", "gog_fields_map", "SUM(gas_million_m3_per_y)"),
        ("top producing wells in Volve", "volve_daily", "SUM(bore_oil_vol)"),
        ("invalid or quarantined Volve records", "volve_daily", "WHERE is_invalid = TRUE"),
        ("crude oil price trend", "eia_prices", "LOWER(name) LIKE '%price%'"),
        ("historical oil production in India", "kaggle_oil_gas", "Units UNVERIFIED"),
        ("EIA oil production in India", "eia_intl", "LOWER(name) LIKE '%production%'"),
        ("monthly Volve production", "volve_monthly", "FROM volve_monthly"),
    ],
)
def test_translate_supported_prompts(
    prompt: str,
    expected_view: str,
    expected_fragment: str,
) -> None:
    result = translate_natural_language(prompt)

    assert {
        "intent_summary",
        "spark_sql",
        "mongodb_query",
        "cassandra_cql",
        "cassandra_note",
    }.issubset(result)
    assert f"FROM {expected_view}" in result["spark_sql"]
    assert expected_fragment in result["spark_sql"]
    assert result["mongodb_query"].startswith("db.")
    assert ".aggregate([" in result["mongodb_query"]
    assert result["cassandra_cql"].lstrip().startswith(("SELECT", "--"))
    assert result["cassandra_note"]


def test_historical_kaggle_output_explicitly_marks_unverified_units() -> None:
    result = translate_natural_language("historical oil production in India")

    assert "Units UNVERIFIED" in result["intent_summary"]
    assert "'Units UNVERIFIED' AS units_note" in result["spark_sql"]
    assert "Units UNVERIFIED" in result["mongodb_query"]
    assert "Units UNVERIFIED" in result["cassandra_cql"]


def test_field_rankings_keep_oil_and_gas_units_separate() -> None:
    oil = translate_natural_language("most production in Iraq")["spark_sql"]
    gas = translate_natural_language("highest gas production by country")["spark_sql"]

    assert "ORDER BY oil_million_bbl_per_y" in oil
    assert "SUM(gas_million_m3_per_y)" not in oil
    assert "SUM(gas_million_m3_per_y)" in gas
    assert "SUM(oil_million_bbl_per_y)" not in gas


@pytest.mark.parametrize("prompt", ["", "show me drilling rig utilization"])
def test_rejects_empty_or_unsupported_prompts(prompt: str) -> None:
    with pytest.raises(ValueError):
        translate_natural_language(prompt)
