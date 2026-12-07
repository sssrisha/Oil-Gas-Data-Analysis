"""Synthetic unit-test fixtures for the Analytics module.

NOTE: These tests use strictly in-memory synthetic PySpark DataFrames to verify
schema compliance and transformation logic when processed Parquet datasets under
Data/processed/ are unavailable. They do NOT represent or replace real data.
"""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import types as T

from src.analytics.anomaly_detection import detect_anomalies
from src.analytics.anomaly_summary import compute_anomaly_summary
from src.analytics.production_analysis import (
    compute_country_production_summary,
    compute_production_by_year,
)
from src.analytics.well_summary import compute_well_summary
from src.common.config import load_config
from src.common.spark_session import get_spark_session


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    """Module-scoped local SparkSession using project config."""
    cfg = load_config()
    cfg.setdefault("spark", {})["shuffle_partitions"] = 2
    session = get_spark_session(cfg, app_name="test-analytics-unit")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def synthetic_volve_daily(spark: SparkSession):
    """In-memory synthetic Volve daily DataFrame matching daily.parquet schema."""
    schema = T.StructType(
        [
            T.StructField("dateprd", T.DateType(), False),
            T.StructField("npd_well_bore_code", T.StringType(), False),
            T.StructField("npd_well_bore_name", T.StringType(), False),
            T.StructField("on_stream_hrs", T.DoubleType(), True),
            T.StructField("avg_downhole_pressure", T.DoubleType(), True),
            T.StructField("avg_downhole_temperature", T.DoubleType(), True),
            T.StructField("bore_oil_vol", T.DoubleType(), True),
            T.StructField("bore_gas_vol", T.DoubleType(), True),
            T.StructField("bore_wat_vol", T.DoubleType(), True),
            T.StructField("bore_wi_vol", T.DoubleType(), True),
            T.StructField("well_type", T.StringType(), False),
            T.StructField("flag_zero_pressure_onstream", T.BooleanType(), False),
            T.StructField("flag_zero_temp_onstream", T.BooleanType(), False),
            T.StructField("flag_negative_volume", T.BooleanType(), False),
            T.StructField("flag_onstream_gt_24", T.BooleanType(), False),
            T.StructField("is_invalid", T.BooleanType(), False),
        ]
    )
    rows = [
        # Valid producer day 1
        (date(2014, 1, 1), "7405", "15/9-F-1 C", 24.0, 250.0, 95.0, 100.0, 1000.0, 10.0, None, "OP", False, False, False, False, False),
        # Valid producer day 2 with zero pressure & temp while on-stream
        (date(2014, 1, 2), "7405", "15/9-F-1 C", 12.0, 0.0, 0.0, 50.0, 500.0, 5.0, None, "OP", True, True, False, False, False),
        # Invalid producer: negative water volume (should be excluded from valid summaries)
        (date(2015, 1, 1), "7405", "15/9-F-1 C", 24.0, 240.0, 95.0, 999.0, 999.0, -10.0, None, "OP", False, False, True, False, True),
        # Invalid producer: on_stream_hrs > 24 (should be excluded from valid summaries)
        (date(2015, 1, 2), "7405", "15/9-F-1 C", 25.0, 240.0, 95.0, 999.0, 999.0, 1.0, None, "OP", False, False, False, True, True),
        # Valid water injector (oil/gas/water are NULL and must remain NULL in well summary)
        (date(2014, 1, 1), "5693", "15/9-F-4", 24.0, None, None, None, None, None, 3000.0, "WI", False, False, False, False, False),
    ]
    return spark.createDataFrame(rows, schema=schema)


def test_production_by_year_schema_and_values(synthetic_volve_daily) -> None:
    df = compute_production_by_year(synthetic_volve_daily)
    assert [(f.name, f.dataType.simpleString()) for f in df.schema.fields] == [
        ("source", "string"),
        ("year", "int"),
        ("commodity", "string"),
        ("total_volume", "double"),
        ("units", "string"),
        ("record_count", "bigint"),
    ]
    rows = df.collect()
    # Only 2014 has valid non-null oil/gas rows (2015 rows are invalid, WI row is NULL)
    assert len(rows) == 2
    by_comm = {r["commodity"]: r for r in rows}
    assert by_comm["oil"]["total_volume"] == pytest.approx(150.0)
    assert by_comm["oil"]["record_count"] == 2
    assert by_comm["oil"]["units"] == "Sm3 (assumed, UNVERIFIED)"
    assert by_comm["gas"]["total_volume"] == pytest.approx(1500.0)
    assert by_comm["gas"]["record_count"] == 2


def test_well_summary_excludes_invalid_and_preserves_nulls(synthetic_volve_daily) -> None:
    df = compute_well_summary(synthetic_volve_daily)
    assert [(f.name, f.dataType.simpleString()) for f in df.schema.fields] == [
        ("npd_well_bore_code", "string"),
        ("npd_well_bore_name", "string"),
        ("well_type", "string"),
        ("first_date", "date"),
        ("last_date", "date"),
        ("active_days", "bigint"),
        ("total_on_stream_hrs", "double"),
        ("total_oil_vol", "double"),
        ("total_gas_vol", "double"),
        ("total_wat_vol", "double"),
        ("total_wi_vol", "double"),
    ]
    by_well = {r["npd_well_bore_code"]: r for r in df.collect()}
    assert by_well["7405"]["active_days"] == 2
    assert by_well["7405"]["total_on_stream_hrs"] == pytest.approx(36.0)
    assert by_well["7405"]["total_oil_vol"] == pytest.approx(150.0)
    assert by_well["7405"]["total_wi_vol"] is None
    # Pure water injector must keep NULL oil/gas/water totals (not 0.0)
    assert by_well["5693"]["total_oil_vol"] is None
    assert by_well["5693"]["total_gas_vol"] is None
    assert by_well["5693"]["total_wat_vol"] is None
    assert by_well["5693"]["total_wi_vol"] == pytest.approx(3000.0)


def test_anomaly_detection_and_summary(synthetic_volve_daily) -> None:
    flags_df = detect_anomalies(synthetic_volve_daily)
    assert [(f.name, f.dataType.simpleString()) for f in flags_df.schema.fields] == [
        ("npd_well_bore_code", "string"),
        ("npd_well_bore_name", "string"),
        ("dateprd", "date"),
        ("anomaly_type", "string"),
        ("severity", "string"),
        ("metric_name", "string"),
        ("metric_value", "double"),
        ("is_invalid", "boolean"),
    ]
    flag_types = [r["anomaly_type"] for r in flags_df.collect()]
    assert sorted(flag_types) == [
        "negative_volume",
        "onstream_gt_24",
        "zero_pressure_onstream",
        "zero_temp_onstream",
    ]

    summary_df = compute_anomaly_summary(flags_df)
    assert [(f.name, f.dataType.simpleString()) for f in summary_df.schema.fields] == [
        ("npd_well_bore_code", "string"),
        ("npd_well_bore_name", "string"),
        ("anomaly_type", "string"),
        ("event_count", "bigint"),
        ("first_date", "date"),
        ("last_date", "date"),
    ]
    assert summary_df.count() == 4


def test_country_production_summary_units_and_latest_year(spark: SparkSession) -> None:
    goget_df = spark.createDataFrame(
        [
            ("Norway", 10.0, 2023, 500.0, 2024),
            ("Norway", 20.0, 2024, 600.0, 2024),
        ],
        ["country_area", "oil_million_bbl_per_y", "oil_data_year", "gas_million_m3_per_y", "gas_data_year"],
    )
    eia_oil_df = spark.createDataFrame(
        [
            ("NOR", "thousand barrels per day", date(2023, 1, 1), 1000.0),
            ("NOR", "thousand barrels per day", date(2024, 1, 1), 2000.0),
        ],
        ["geography", "units", "period_date", "value"],
    )
    eia_gas_df = spark.createDataFrame(
        [
            ("NOR", "billion cubic meters", date(2024, 1, 1), 2.0),
            (None, "million cubic feet", date(2024, 1, 1), 100.0),
        ],
        T.StructType(
            [
                T.StructField("geography", T.StringType(), True),
                T.StructField("units", T.StringType(), False),
                T.StructField("period_date", T.DateType(), False),
                T.StructField("value", T.DoubleType(), False),
            ]
        ),
    )

    df = compute_country_production_summary(
        goget_map_df=goget_df,
        eia_oil_intl_df=eia_oil_df,
        eia_gas_df=eia_gas_df,
    )
    assert [(f.name, f.dataType.simpleString()) for f in df.schema.fields] == [
        ("country_name", "string"),
        ("geography", "string"),
        ("source", "string"),
        ("commodity", "string"),
        ("latest_year", "int"),
        ("latest_value", "double"),
        ("units", "string"),
    ]
    rows = {(r["source"], r["commodity"]): r for r in df.collect()}
    assert rows[("goget", "oil")]["latest_year"] == 2024
    assert rows[("goget", "oil")]["latest_value"] == pytest.approx(20.0)
    assert rows[("goget", "oil")]["units"] == "million bbl/y"
    assert rows[("goget", "gas")]["latest_value"] == pytest.approx(1100.0)
    assert rows[("goget", "gas")]["units"] == "million m3/y"
    assert rows[("eia_intl", "oil")]["latest_value"] == pytest.approx(2000.0 * 0.365)
    assert rows[("eia_intl", "oil")]["units"] == "million bbl/y"
    assert rows[("eia_ng", "gas")]["latest_value"] == pytest.approx(2000.0)
    assert rows[("eia_ng", "gas")]["units"] == "million m3/y"
