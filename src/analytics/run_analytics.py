"""Main execution pipeline for the Analytics module."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.analytics.anomaly_detection import run_anomaly_detection
from src.analytics.anomaly_summary import run_anomaly_summary
from src.analytics.production_analysis import (
    EIA_GAS_REL_PATH,
    EIA_OIL_INTL_REL_PATH,
    GOGET_MAP_REL_PATH,
    run_country_production_summary,
    run_production_analysis,
)
from src.analytics.well_summary import run_well_summary
from src.common.config import load_config, resolve_data_path
from src.common.spark_session import get_spark_session

VOLVE_DAILY_REL_PATH = "Data/processed/volve/daily.parquet"
VOLVE_MONTHLY_REL_PATH = "Data/processed/volve/monthly.parquet"


def _check_required_local_inputs(cfg: dict, rel_paths: list[str]) -> list[str]:
    """Return list of missing local input paths when storage_backend is 'local'."""
    if cfg.get("storage_backend", "local") != "local":
        return []
    missing: list[str] = []
    for rel in rel_paths:
        resolved = resolve_data_path(rel, cfg)
        if not Path(resolved).exists():
            missing.append(f"{rel} (expected at: {resolved})")
    return missing


def report_monthly_statistics(monthly_df: DataFrame) -> None:
    """Print schema, row count, and summary statistics for monthly.parquet."""
    print("\n=== Volve Monthly Dataset (Data/processed/volve/monthly.parquet) ===")
    monthly_df.printSchema()
    row_count = monthly_df.count()
    print(f"Monthly row count: {row_count}")

    stats = monthly_df.agg(
        F.countDistinct("npd_code").alias("distinct_wells"),
        F.min("year").alias("min_year"),
        F.max("year").alias("max_year"),
        F.sum("on_stream").alias("total_on_stream_hrs"),
        F.sum("oil").alias("total_oil_sm3"),
        F.sum("gas").alias("total_gas_sm3"),
        F.sum("water").alias("total_water_sm3"),
        F.sum("wi").alias("total_wi_sm3"),
    ).collect()[0]

    print(
        f"Monthly summary: distinct_wells={stats['distinct_wells']}, "
        f"years={stats['min_year']}..{stats['max_year']}, "
        f"total_on_stream_hrs={stats['total_on_stream_hrs']}, "
        f"total_oil_sm3={stats['total_oil_sm3']}, "
        f"total_gas_sm3={stats['total_gas_sm3']}, "
        f"total_water_sm3={stats['total_water_sm3']}, "
        f"total_wi_sm3={stats['total_wi_sm3']}"
    )


def main() -> None:
    """Run all Analytics tasks and save Parquet outputs under Data/analytics/."""
    cfg = load_config()
    required_inputs = [
        VOLVE_DAILY_REL_PATH,
        VOLVE_MONTHLY_REL_PATH,
        GOGET_MAP_REL_PATH,
        EIA_OIL_INTL_REL_PATH,
        EIA_GAS_REL_PATH,
    ]
    missing_inputs = _check_required_local_inputs(cfg, required_inputs)
    if missing_inputs:
        raise FileNotFoundError(
            "Missing required processed input dataset(s):\n  - "
            + "\n  - ".join(missing_inputs)
            + "\nPlace raw datasets under Data/raw/ and run `python -m src.clean.clean_all` "
            "and `python -m src.clean.curate_eia` first."
        )

    spark = get_spark_session(cfg, app_name="oilgas-analytics-pipeline")

    try:
        daily_df = spark.read.parquet(resolve_data_path(VOLVE_DAILY_REL_PATH, cfg))
        print("\n=== Volve Daily Dataset (Data/processed/volve/daily.parquet) ===")
        daily_df.printSchema()
        print(f"Daily row count: {daily_df.count()}")

        monthly_df = spark.read.parquet(resolve_data_path(VOLVE_MONTHLY_REL_PATH, cfg))
        report_monthly_statistics(monthly_df)

        print("\n--- Running Yearly Production Analysis ---")
        prod_df, prod_out = run_production_analysis(spark, cfg, daily_df=daily_df)
        print(f"Saved {prod_df.count()} rows -> {prod_out}")

        print("\n--- Running Well Production Summary ---")
        well_df, well_out = run_well_summary(spark, cfg, daily_df=daily_df)
        print(f"Saved {well_df.count()} rows -> {well_out}")

        print("\n--- Running Anomaly Detection ---")
        flags_df, flags_out = run_anomaly_detection(spark, cfg, daily_df=daily_df)
        print(f"Saved {flags_df.count()} rows -> {flags_out}")

        print("\n--- Running Anomaly Summary ---")
        summary_df, summary_out = run_anomaly_summary(
            spark, cfg, anomaly_flags_df=flags_df
        )
        print(f"Saved {summary_df.count()} rows -> {summary_out}")

        print("\n--- Running Country Production Summary (GOGET + EIA) ---")
        country_df, country_out = run_country_production_summary(spark, cfg)
        print(f"Saved {country_df.count()} rows -> {country_out}")

        print("\nAnalytics pipeline completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
