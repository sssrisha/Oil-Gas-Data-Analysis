"""Well-level production summary calculations from Volve daily data."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.common.config import load_config, resolve_data_path
from src.common.spark_session import get_spark_session

VOLVE_DAILY_REL_PATH = "Data/processed/volve/daily.parquet"
OUTPUT_REL_PATH = "Data/analytics/well_production_summary.parquet"


def compute_well_summary(daily_df: DataFrame) -> DataFrame:
    """Compute well-level production summaries excluding invalid records.

    Preserves well IDs as strings and does not replace null production
    measurements with zero.
    """
    valid_df = daily_df.filter(~F.coalesce(F.col("is_invalid"), F.lit(False)))

    return (
        valid_df.withColumn(
            "npd_well_bore_code",
            F.col("npd_well_bore_code").cast(T.StringType()),
        )
        .groupBy("npd_well_bore_code", "npd_well_bore_name", "well_type")
        .agg(
            F.min("dateprd").cast(T.DateType()).alias("first_date"),
            F.max("dateprd").cast(T.DateType()).alias("last_date"),
            F.sum(
                F.when(F.col("on_stream_hrs") > 0, F.lit(1)).otherwise(F.lit(0))
            )
            .cast(T.LongType())
            .alias("active_days"),
            F.sum("on_stream_hrs").cast(T.DoubleType()).alias("total_on_stream_hrs"),
            F.sum("bore_oil_vol").cast(T.DoubleType()).alias("total_oil_vol"),
            F.sum("bore_gas_vol").cast(T.DoubleType()).alias("total_gas_vol"),
            F.sum("bore_wat_vol").cast(T.DoubleType()).alias("total_wat_vol"),
            F.sum("bore_wi_vol").cast(T.DoubleType()).alias("total_wi_vol"),
        )
        .orderBy("npd_well_bore_code", "well_type")
    )


def run_well_summary(
    spark: SparkSession,
    cfg: dict[str, Any] | None = None,
    daily_df: DataFrame | None = None,
) -> tuple[DataFrame, str]:
    """Run well-level summary and write output Parquet."""
    active_cfg = cfg if cfg is not None else load_config()
    if daily_df is None:
        daily_path = resolve_data_path(VOLVE_DAILY_REL_PATH, active_cfg)
        daily_df = spark.read.parquet(daily_path)

    result_df = compute_well_summary(daily_df)
    output_path = resolve_data_path(OUTPUT_REL_PATH, active_cfg)
    result_df.write.mode("overwrite").parquet(output_path)
    return result_df, output_path


def main() -> None:
    """Standalone entry point for well production summary."""
    cfg = load_config()
    spark = get_spark_session(cfg, app_name="volve-well-summary")
    try:
        result_df, output_path = run_well_summary(spark, cfg)
        print(f"Wrote {result_df.count()} rows to {output_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
