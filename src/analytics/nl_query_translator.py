"""Offline, schema-aware natural-language query templates for the dashboard."""

from __future__ import annotations

import json
import re
from typing import Any


_COUNTRIES = {
    "india": ("India", "IND"),
    "iraq": ("Iraq", "IRQ"),
    "saudi arabia": ("Saudi Arabia", "SAU"),
    "saudi": ("Saudi Arabia", "SAU"),
    "united states": ("United States", "USA"),
    "usa": ("United States", "USA"),
    "united kingdom": ("United Kingdom", "GBR"),
    "uk": ("United Kingdom", "GBR"),
    "canada": ("Canada", "CAN"),
    "norway": ("Norway", "NOR"),
    "china": ("China", "CHN"),
    "russia": ("Russia", "RUS"),
    "brazil": ("Brazil", "BRA"),
    "iran": ("Iran", "IRN"),
    "kuwait": ("Kuwait", "KWT"),
    "uae": ("United Arab Emirates", "ARE"),
    "united arab emirates": ("United Arab Emirates", "ARE"),
}
_COUNTRY_ALIASES = sorted(_COUNTRIES, key=len, reverse=True)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _mongo_string(value: str) -> str:
    return json.dumps(value, ensure_ascii=True)


def _cql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _extract_country(prompt: str) -> tuple[str, str | None] | None:
    for alias in _COUNTRY_ALIASES:
        if re.search(rf"\b{re.escape(alias)}\b", prompt):
            return _COUNTRIES[alias]

    match = re.search(r"\b(?:in|for)\s+([a-z][a-z .'-]*?)(?:[?.!,]|$)", prompt)
    if not match:
        return None
    candidate = re.split(r"\b(?:by|with|since|during)\b", match.group(1), maxsplit=1)[0].strip()
    candidate = re.sub(r"\s+", " ", candidate)
    if not candidate or not re.fullmatch(r"[a-z][a-z .'-]*", candidate):
        return None
    return candidate.title(), None


def _country_sql_filter(country: tuple[str, str | None], view: str) -> str:
    name, iso3 = country
    literal = _sql_literal(name.lower())
    if view == "eia_intl" and iso3:
        name_pattern = _sql_literal(f"%{name.lower()}%")
        return (
            f"(LOWER(geography) = LOWER({_sql_literal(iso3)}) "
            f"OR LOWER(name) LIKE {name_pattern})"
        )
    if view == "eia_intl":
        return f"LOWER(name) LIKE {_sql_literal(f'%{name.lower()}%')}"
    column = "cty_name" if view == "kaggle_oil_gas" else "country_area"
    return f"LOWER({column}) = {literal}"


def _result(
    *,
    summary: str,
    spark_sql: str,
    mongo_collection: str,
    mongo_pipeline: str,
    cassandra_cql: str,
    cassandra_note: str,
) -> dict[str, str]:
    return {
        "intent_summary": summary,
        "spark_sql": spark_sql.strip(),
        "mongodb_query": f"db.{mongo_collection}.aggregate({mongo_pipeline})",
        "cassandra_cql": cassandra_cql.strip(),
        "cassandra_note": cassandra_note,
    }


def _top_fields(prompt: str, country: tuple[str, str | None] | None) -> dict[str, str]:
    metric = (
        ("gas_million_m3_per_y", "gas", "million m3/y")
        if re.search(r"\bgas\b", prompt)
        else ("oil_million_bbl_per_y", "oil", "million bbl/y")
    )
    column, commodity, units = metric
    where = [f"{column} IS NOT NULL"]
    mongo_match: dict[str, Any] = {column: {"$ne": None}}
    if country:
        name, _iso3 = country
        where.append(f"LOWER(country_area) = {_sql_literal(name.lower())}")
        mongo_match["country_area"] = name
        scope = f" in {name}"
    else:
        scope = ""
    sql_filter = " AND ".join(where)
    summary = (
        f"Ranks GOGET fields from gog_fields_map{scope} by {commodity} production only ({units}). "
        "Oil and gas are separate metrics; no cross-unit total is calculated."
    )
    mongo_filter = json.dumps(mongo_match, ensure_ascii=True)
    country_cql = f" WHERE country_area = {_cql_literal(country[0])}" if country else ""
    partition_note = (
        "CQL requires country_area as a partition key for the country-filtered read; "
        f"{column} must be a clustering column for server-side ranking. Otherwise rank client-side."
        if country
        else "This is a full-table read; for efficient ranking, partition by country_area and model "
        f"{column} as a clustering key. Aggregate/rank across partitions client-side."
    )
    return _result(
        summary=summary,
        spark_sql=f"""
SELECT
  unit_name,
  country_area,
  fuel_type,
  status,
  oil_million_bbl_per_y,
  oil_data_year,
  gas_million_m3_per_y,
  gas_data_year
FROM gog_fields_map
WHERE {sql_filter}
ORDER BY {column} DESC NULLS LAST
LIMIT 10
""",
        mongo_collection="gog_fields_map",
        mongo_pipeline=(
            f"[{{ $match: {mongo_filter} }}, "
            f"{{ $sort: {{ {column}: -1 }} }}, {{ $limit: 10 }}]"
        ),
        cassandra_cql=(
            "SELECT unit_name, country_area, fuel_type, status, oil_million_bbl_per_y, "
            f"oil_data_year, gas_million_m3_per_y, gas_data_year FROM gog_fields_map{country_cql};"
        ),
        cassandra_note=partition_note,
    )


def _gas_by_country() -> dict[str, str]:
    return _result(
        summary=(
            "Ranks countries from gog_fields_map by the sum of gas production only (million m3/y). "
            "Oil production is not included or combined with gas."
        ),
        spark_sql="""
SELECT
  country_area,
  SUM(gas_million_m3_per_y) AS gas_million_m3_per_y
FROM gog_fields_map
GROUP BY country_area
ORDER BY gas_million_m3_per_y DESC NULLS LAST
LIMIT 20
""",
        mongo_collection="gog_fields_map",
        mongo_pipeline=(
            "[{ $group: { _id: \"$country_area\", "
            "gas_million_m3_per_y: { $sum: \"$gas_million_m3_per_y\" } } }, "
            "{ $sort: { gas_million_m3_per_y: -1 } }, { $limit: 20 }]"
        ),
        cassandra_cql=(
            "SELECT country_area, gas_million_m3_per_y FROM gog_fields_map;"
        ),
        cassandra_note=(
            "CQL has no equivalent global GROUP BY/SUM ranking here. Partition by country_area, "
            "then aggregate gas_million_m3_per_y within each partition or client-side; gas units "
            "remain separate from oil."
        ),
    )


def _volve_well_rank() -> dict[str, str]:
    return _result(
        summary=(
            "Ranks producer wellbores from volve_daily by summed oil volume only "
            "(Sm3 assumed, UNVERIFIED). "
            "Invalid producer rows remain included and are counted; missing oil values are reported, "
            "not imputed. Gas and water are not added."
        ),
        spark_sql="""
SELECT
  npd_well_bore_name,
  COUNT(*) AS row_count,
  SUM(bore_oil_vol) AS oil_volume_sm3_assumed_unverified,
  SUM(CASE WHEN bore_oil_vol IS NULL THEN 1 ELSE 0 END) AS missing_oil_rows,
  SUM(CASE WHEN is_invalid THEN 1 ELSE 0 END) AS invalid_rows
FROM volve_daily
WHERE is_producer = TRUE
GROUP BY npd_well_bore_name
ORDER BY oil_volume_sm3_assumed_unverified DESC NULLS LAST
LIMIT 10
""",
        mongo_collection="volve_daily",
        mongo_pipeline=(
            "[{ $match: { is_producer: true } }, "
            "{ $group: { _id: \"$npd_well_bore_name\", row_count: { $sum: 1 }, "
            "oil_volume_sm3_assumed_unverified: { $sum: \"$bore_oil_vol\" }, "
            "missing_oil_rows: { $sum: { $cond: [{ $eq: [\"$bore_oil_vol\", null] }, 1, 0] } }, "
            "invalid_rows: { $sum: { $cond: [\"$is_invalid\", 1, 0] } } } }, "
            "{ $sort: { oil_volume_sm3_assumed_unverified: -1 } }, { $limit: 10 }]"
        ),
        cassandra_cql=(
            "SELECT npd_well_bore_name, bore_oil_vol, is_invalid FROM volve_daily;"
        ),
        cassandra_note=(
            "CQL cannot perform this cross-well SUM ranking as written. Partition rows by "
            "npd_well_bore_code and cluster by dateprd; sum oil and rank wells client-side. "
            "Oil units remain UNVERIFIED."
        ),
    )


def _volve_anomalies() -> dict[str, str]:
    return _result(
        summary=(
            "Selects volve_daily rows marked invalid (negative oil/gas/water volume or "
            "on-stream hours above 24); these are the records copied to quarantine. "
            "Missing measurements and genuine extremes are not removed."
        ),
        spark_sql="""
SELECT
  dateprd,
  npd_well_bore_name,
  bore_oil_vol,
  bore_gas_vol,
  bore_wat_vol,
  flag_negative_volume,
  flag_onstream_gt_24,
  is_invalid
FROM volve_daily
WHERE is_invalid = TRUE
ORDER BY dateprd, npd_well_bore_name
""",
        mongo_collection="volve_daily",
        mongo_pipeline=(
            "[{ $match: { is_invalid: true } }, "
            "{ $project: { dateprd: 1, npd_well_bore_name: 1, bore_oil_vol: 1, "
            "bore_gas_vol: 1, bore_wat_vol: 1, flag_negative_volume: 1, "
            "flag_onstream_gt_24: 1, is_invalid: 1 } }, "
            "{ $sort: { dateprd: 1, npd_well_bore_name: 1 } }]"
        ),
        cassandra_cql=(
            "SELECT dateprd, npd_well_bore_name, bore_oil_vol, bore_gas_vol, bore_wat_vol, "
            "flag_negative_volume, flag_onstream_gt_24, is_invalid FROM volve_daily "
            "WHERE is_invalid = true;"
        ),
        cassandra_note=(
            "For this CQL filter, is_invalid must be a partition key or indexed/denormalized "
            "query dimension; dateprd can be a clustering column. Missing values and extremes "
            "remain represented."
        ),
    )


def _kaggle_history(country: tuple[str, str | None]) -> dict[str, str]:
    name, _iso3 = country
    literal = _sql_literal(name.lower())
    return _result(
        summary=(
            f"Returns the kaggle_oil_gas 1932-2014 oil-production series for {name} by year. "
            "Units UNVERIFIED; oil and gas metrics are not combined."
        ),
        spark_sql=f"""
SELECT
  cty_name,
  year,
  oil_prod32_14 AS oil_prod32_14_units_unverified,
  'Units UNVERIFIED' AS units_note
FROM kaggle_oil_gas
WHERE LOWER(cty_name) = {literal}
ORDER BY year
""",
        mongo_collection="kaggle_oil_gas",
        mongo_pipeline=(
            f"[{{ $match: {{ cty_name: {{ $regex: {_mongo_string(name)}, $options: \"i\" }} }} }}, "
            "{ $addFields: { units_note: \"Units UNVERIFIED\" } }, "
            "{ $project: { cty_name: 1, year: 1, oil_prod32_14: 1, units_note: 1 } }, "
            "{ $sort: { year: 1 } }]"
        ),
        cassandra_cql=(
            "-- Units UNVERIFIED\n"
            "SELECT cty_name, year, oil_prod32_14 FROM kaggle_oil_gas "
            f"WHERE cty_name = {_cql_literal(name)};"
        ),
        cassandra_note=(
            "CQL requires cty_name as a partition key; year should be a clustering column "
            "for ordered historical reads. Production units are UNVERIFIED."
        ),
    )


def _eia_international(country: tuple[str, str | None]) -> dict[str, str]:
    name, iso3 = country
    country_filter = _country_sql_filter(country, "eia_intl")
    production_filter = "LOWER(name) LIKE '%oil%' AND LOWER(name) LIKE '%production%'"
    if iso3:
        mongo_country_filter = (
            "{ $or: [ "
            f"{{ geography: {{ $regex: {_mongo_string(iso3)}, $options: \"i\" }} }}, "
            f"{{ name: {{ $regex: {_mongo_string(name)}, $options: \"i\" }} }} "
            "] }"
        )
    else:
        mongo_country_filter = (
            f"{{ name: {{ $regex: {_mongo_string(name)}, $options: \"i\" }} }}"
        )
    return _result(
        summary=(
            f"Returns matching eia_intl international oil-production series for {name}, preserving "
            "each series and its units. No values with different units or series are summed."
        ),
        spark_sql=f"""
SELECT geography, name, series_id, units, frequency, period_date, value
FROM eia_intl
WHERE {production_filter}
  AND {country_filter}
ORDER BY units, frequency, series_id, period_date
""",
        mongo_collection="eia_intl",
        mongo_pipeline=(
            "[{ $match: { $and: [ "
            "{ name: { $regex: \"oil\", $options: \"i\" } }, "
            "{ name: { $regex: \"production\", $options: \"i\" } }, "
            f"{mongo_country_filter} "
            "] }}, "
            "{ $project: { geography: 1, name: 1, series_id: 1, units: 1, "
            "frequency: 1, period_date: 1, value: 1 } }, "
            "{ $sort: { units: 1, frequency: 1, series_id: 1, period_date: 1 } }]"
        ),
        cassandra_cql=(
            "SELECT geography, name, series_id, units, frequency, period_date, value "
            "FROM eia_intl;"
        ),
        cassandra_note=(
            "Model series_id (or geography plus series_id) as the partition key and period_date "
            "as a clustering column; filter/rank per series. Values remain separated by units."
        ),
    )


def _eia_prices(prompt: str) -> dict[str, str]:
    if "crude" in prompt:
        commodity_filter = "LOWER(name) LIKE '%crude%' AND LOWER(name) LIKE '%oil%'"
        description = "crude oil"
        mongo_commodity_match = (
            "{ name: { $regex: \"crude\", $options: \"i\" } }, "
            "{ name: { $regex: \"oil\", $options: \"i\" } }"
        )
    elif "gas" in prompt:
        commodity_filter = "LOWER(name) LIKE '%gas%'"
        description = "natural gas"
        mongo_commodity_match = "{ name: { $regex: \"gas\", $options: \"i\" } }"
    else:
        commodity_filter = "LOWER(name) LIKE '%oil%'"
        description = "oil"
        mongo_commodity_match = "{ name: { $regex: \"oil\", $options: \"i\" } }"
    return _result(
        summary=(
            f"Returns eia_prices EIA {description}-price time-series rows without aggregation. Units, source, "
            "frequency, and series remain visible and are not mixed."
        ),
        spark_sql=f"""
SELECT source, series_id, name, units, frequency, period_date, value
FROM eia_prices
WHERE LOWER(name) LIKE '%price%'
  AND {commodity_filter}
ORDER BY units, frequency, source, series_id, period_date
""",
        mongo_collection="eia_prices",
        mongo_pipeline=(
            f"[{{ $match: {{ $and: [ {{ name: {{ $regex: \"price\", $options: \"i\" }} }}, "
            f"{mongo_commodity_match} ] }} }}, "
            "{ $project: { source: 1, series_id: 1, name: 1, units: 1, "
            "frequency: 1, period_date: 1, value: 1 } }, "
            "{ $sort: { units: 1, frequency: 1, source: 1, series_id: 1, period_date: 1 } }]"
        ),
        cassandra_cql=(
            "SELECT source, series_id, name, units, frequency, period_date, value FROM eia_prices;"
        ),
        cassandra_note=(
            "Model series_id as the partition key and period_date as a clustering column. "
            "Read and chart one series at a time; units and frequency remain distinct."
        ),
    )


def _volve_monthly() -> dict[str, str]:
    return _result(
        summary=(
            "Returns volve_monthly measurements by well and month. Oil, gas, water, and injection "
            "water remain separate; units are UNVERIFIED. Missing measurements are retained."
        ),
        spark_sql="""
SELECT wellbore_name, npd_code, year, month, oil, gas, water, wi
FROM volve_monthly
ORDER BY wellbore_name, year, month
""",
        mongo_collection="volve_monthly",
        mongo_pipeline=(
            "[{ $project: { wellbore_name: 1, npd_code: 1, year: 1, month: 1, "
            "oil: 1, gas: 1, water: 1, wi: 1 } }, "
            "{ $sort: { wellbore_name: 1, year: 1, month: 1 } }]"
        ),
        cassandra_cql=(
            "SELECT wellbore_name, npd_code, year, month, oil, gas, water, wi FROM volve_monthly;"
        ),
        cassandra_note=(
            "Model wellbore_name as the partition key and year/month as clustering columns. "
            "Each volume field remains separate; units are UNVERIFIED."
        ),
    )


def translate_natural_language(prompt: str) -> dict[str, str]:
    """Translate a supported prompt into Spark SQL and illustrative NoSQL equivalents."""
    if not isinstance(prompt, str) or not prompt.strip():
        raise ValueError("Enter a natural-language query.")

    normalized = re.sub(r"\s+", " ", prompt).strip().lower()
    country = _extract_country(normalized)
    has_rank = bool(re.search(r"\b(top|most|highest|largest|rank)\b", normalized))

    if "price" in normalized:
        return _eia_prices(normalized)
    if any(term in normalized for term in ("quarantin", "anomal", "invalid")):
        return _volve_anomalies()
    if "volve" in normalized and "month" in normalized:
        return _volve_monthly()
    if "volve" in normalized and (has_rank or "well" in normalized or "produc" in normalized):
        return _volve_well_rank()
    if "gas" in normalized and "country" in normalized and has_rank:
        return _gas_by_country()
    if country and "production" in normalized and any(
        term in normalized for term in ("eia", "international")
    ):
        return _eia_international(country)
    if any(term in normalized for term in ("historical", "history", "over time")):
        if country and "oil" in normalized:
            return _kaggle_history(country)
        raise ValueError("Historical queries need a country and an oil-production metric.")
    if "field" in normalized or (country and has_rank and "production" in normalized):
        return _top_fields(normalized, country)
    if country and "production" in normalized:
        return _eia_international(country)
    raise ValueError(
        "I could not match that prompt. Try a country/field production, Volve well or anomaly, "
        "crude oil price, or historical oil-production query."
    )
