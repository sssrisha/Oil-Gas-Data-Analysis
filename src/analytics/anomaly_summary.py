"""Anomaly summary aggregation by well and anomaly type."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.common.config import load_config, resolve_data_path
from src.common.spark_session import get_spark_session

ANOMALY_FLAGS_REL_PATH = "Data/analytics/anomaly_flags.parquet"
OUTPUT_REL_PATH = "Data/analytics/anomaly_summary.parquet"


def compute_anomaly_summary(anomaly_flags_df: DataFrame) -> DataFrame:
    """Summarize anomaly events by well and anomaly_type."""
    return (
        anomaly_flags_df.withColumn(
            "npd_well_bore_code",
            F.col("npd_well_bore_code").cast(T.StringType()),
        )
        .groupBy("npd_well_bore_code", "npd_well_bore_name", "anomaly_type")
        .agg(
            F.count(F.lit(1)).cast(T.LongType()).alias("event_count"),
            F.min("dateprd").cast(T.DateType()).alias("first_date"),
            F.max("dateprd").cast(T.DateType()).alias("last_date"),
        )
        .orderBy("npd_well_bore_code", "anomaly_type")
    )


def run_anomaly_summary(
    spark: SparkSession,
    cfg: dict[str, Any] | None = None,
    anomaly_flags_df: DataFrame | None = None,
) -> tuple[DataFrame, str]:
    """Run anomaly summary and write output Parquet."""
    active_cfg = cfg if cfg is not None else load_config()
    if anomaly_flags_df is None:
        flags_path = resolve_data_path(ANOMALY_FLAGS_REL_PATH, active_cfg)
        anomaly_flags_df = spark.read.parquet(flags_path)

    result_df = compute_anomaly_summary(anomaly_flags_df)
    output_path = resolve_data_path(OUTPUT_REL_PATH, active_cfg)
    result_df.write.mode("overwrite").parquet(output_path)
    return result_df, output_path


def main() -> None:
    """Standalone entry point for anomaly summary."""
    cfg = load_config()
    spark = get_spark_session(cfg, app_name="volve-anomaly-summary")
    try:
        result_df, output_path = run_anomaly_summary(spark, cfg)
        print(f"Wrote {result_df.count()} rows to {output_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
