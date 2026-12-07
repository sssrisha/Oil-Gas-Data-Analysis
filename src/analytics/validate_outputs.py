"""Validation suite for generated Analytics Parquet outputs."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import load_config, resolve_data_path
from src.common.spark_session import get_spark_session

EXPECTED_SCHEMAS: dict[str, dict[str, str]] = {
    "Data/analytics/production_by_year.parquet": {
        "source": "string",
        "year": "int",
        "commodity": "string",
        "total_volume": "double",
        "units": "string",
        "record_count": "bigint",
    },
    "Data/analytics/well_production_summary.parquet": {
        "npd_well_bore_code": "string",
        "npd_well_bore_name": "string",
        "well_type": "string",
        "first_date": "date",
        "last_date": "date",
        "active_days": "bigint",
        "total_on_stream_hrs": "double",
        "total_oil_vol": "double",
        "total_gas_vol": "double",
        "total_wat_vol": "double",
        "total_wi_vol": "double",
    },
    "Data/analytics/country_production_summary.parquet": {
        "country_name": "string",
        "geography": "string",
        "source": "string",
        "commodity": "string",
        "latest_year": "int",
        "latest_value": "double",
        "units": "string",
    },
    "Data/analytics/anomaly_flags.parquet": {
        "npd_well_bore_code": "string",
        "npd_well_bore_name": "string",
        "dateprd": "date",
        "anomaly_type": "string",
        "severity": "string",
        "metric_name": "string",
        "metric_value": "double",
        "is_invalid": "boolean",
    },
    "Data/analytics/anomaly_summary.parquet": {
        "npd_well_bore_code": "string",
        "npd_well_bore_name": "string",
        "anomaly_type": "string",
        "event_count": "bigint",
        "first_date": "date",
        "last_date": "date",
    },
}


def _check_schema(df: DataFrame, expected: dict[str, str], label: str) -> bool:
    """Verify required columns and exact Spark data types."""
    actual = {field.name: field.dataType.simpleString() for field in df.schema.fields}
    passed = True

    missing = [col for col in expected if col not in actual]
    extra = [col for col in actual if col not in expected]
    if missing:
        print(f"FAIL [{label}] Missing columns: {missing}")
        passed = False
    if extra:
        print(f"FAIL [{label}] Unexpected columns: {extra}")
        passed = False

    for col, exp_type in expected.items():
        if col in actual and actual[col] != exp_type:
            print(
                f"FAIL [{label}] Column '{col}' type mismatch: "
                f"expected {exp_type}, got {actual[col]}"
            )
            passed = False

    if passed:
        print(f"PASS [{label}] Schema and data types match interface.")
    return passed


def _print_null_counts(df: DataFrame, label: str) -> None:
    """Print null counts for every column in the DataFrame."""
    null_exprs = [
        F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in df.columns
    ]
    counts = df.agg(*null_exprs).collect()[0].asDict()
    print(f"INFO [{label}] Null counts: {counts}")


def _validate_business_rules(spark: SparkSession, cfg: dict) -> bool:
    """Run domain-specific checks on the generated analytics tables."""
    all_ok = True

    prod_df = spark.read.parquet(
        resolve_data_path("Data/analytics/production_by_year.parquet", cfg)
    )
    commodities = {
        row["commodity"] for row in prod_df.select("commodity").distinct().collect()
    }
    if commodities == {"oil", "gas"}:
        print("PASS [production_by_year] Oil and gas are kept separate.")
    else:
        print(f"FAIL [production_by_year] Unexpected commodities: {commodities}")
        all_ok = False

    country_df = spark.read.parquet(
        resolve_data_path("Data/analytics/country_production_summary.parquet", cfg)
    )
    unit_pairs = {
        (row["commodity"], row["units"])
        for row in country_df.select("commodity", "units").distinct().collect()
    }
    expected_pairs = {("oil", "million bbl/y"), ("gas", "million m3/y")}
    if unit_pairs == expected_pairs:
        print("PASS [country_production_summary] Oil (million bbl/y) and gas (million m3/y) are separate.")
    else:
        print(f"FAIL [country_production_summary] Unexpected (commodity, units): {unit_pairs}")
        all_ok = False

    well_df = spark.read.parquet(
        resolve_data_path("Data/analytics/well_production_summary.parquet", cfg)
    )
    neg_wells = well_df.filter(
        (F.col("total_oil_vol") < 0)
        | (F.col("total_gas_vol") < 0)
        | (F.col("total_wat_vol") < 0)
        | (F.col("total_wi_vol") < 0)
    ).count()
    if neg_wells == 0:
        print("PASS [well_production_summary] No negative totals (invalid rows excluded).")
    else:
        print(f"FAIL [well_production_summary] Found {neg_wells} rows with negative totals.")
        all_ok = False

    flags_df = spark.read.parquet(
        resolve_data_path("Data/analytics/anomaly_flags.parquet", cfg)
    )
    bad_invalid_flags = flags_df.filter(
        F.col("anomaly_type").isin("negative_volume", "onstream_gt_24", "invalid_record")
        & ~F.col("is_invalid")
    ).count()
    if bad_invalid_flags == 0:
        print("PASS [anomaly_flags] Invalid record flags are consistent.")
    else:
        print(
            f"FAIL [anomaly_flags] {bad_invalid_flags} critical invalid anomalies "
            "have is_invalid != True."
        )
        all_ok = False

    return all_ok


def main() -> None:
    """Validate all 5 analytics outputs and exit non-zero on failure."""
    cfg = load_config()
    spark = get_spark_session(cfg, app_name="oilgas-analytics-validate")
    overall_pass = True

    try:
        for rel_path, expected_schema in EXPECTED_SCHEMAS.items():
            resolved = resolve_data_path(rel_path, cfg)
            exists = Path(resolved).exists() if cfg.get("storage_backend") == "local" else True
            if not exists:
                print(f"FAIL [{rel_path}] Output does not exist at {resolved}")
                overall_pass = False
                continue

            df = spark.read.parquet(resolved)
            row_count = df.count()
            if row_count > 0:
                print(f"PASS [{rel_path}] Exists with {row_count} rows.")
            else:
                print(f"FAIL [{rel_path}] Output is empty (0 rows).")
                overall_pass = False

            if not _check_schema(df, expected_schema, rel_path):
                overall_pass = False
            _print_null_counts(df, rel_path)

        if overall_pass:
            if not _validate_business_rules(spark, cfg):
                overall_pass = False

        print(f"\nOVERALL VALIDATION: {'PASS' if overall_pass else 'FAIL'}")
        if not overall_pass:
            sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
