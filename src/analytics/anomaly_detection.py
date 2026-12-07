"""Anomaly detection on Volve daily data using documented quality flags."""

from __future__ import annotations

from functools import reduce
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.common.config import load_config, resolve_data_path
from src.common.spark_session import get_spark_session

VOLVE_DAILY_REL_PATH = "Data/processed/volve/daily.parquet"
OUTPUT_REL_PATH = "Data/analytics/anomaly_flags.parquet"


def _select_anomaly_events(
    df: DataFrame,
    condition: F.Column,
    anomaly_type: str,
    severity: str,
    metric_name: str,
    metric_col: str | None,
) -> DataFrame:
    """Project matching rows into the standardized anomaly_flags schema."""
    metric_expr = (
        F.col(metric_col).cast(T.DoubleType())
        if metric_col is not None
        else F.lit(None).cast(T.DoubleType())
    )
    return df.filter(condition).select(
        F.col("npd_well_bore_code").cast(T.StringType()).alias("npd_well_bore_code"),
        F.col("npd_well_bore_name").cast(T.StringType()).alias("npd_well_bore_name"),
        F.col("dateprd").cast(T.DateType()).alias("dateprd"),
        F.lit(anomaly_type).cast(T.StringType()).alias("anomaly_type"),
        F.lit(severity).cast(T.StringType()).alias("severity"),
        F.lit(metric_name).cast(T.StringType()).alias("metric_name"),
        metric_expr.alias("metric_value"),
        F.coalesce(F.col("is_invalid"), F.lit(False))
        .cast(T.BooleanType())
        .alias("is_invalid"),
    )


def detect_anomalies(daily_df: DataFrame) -> DataFrame:
    """Detect operational and data-quality anomalies using existing flags.

    Checks:
    - Zero downhole pressure during on-stream operation.
    - Zero downhole temperature during on-stream operation.
    - Negative production volumes (oil, gas, water checked individually).
    - On-stream hours > 24.
    - Any remaining invalid records not covered by the specific invalid flags.
    """
    zero_pressure = _select_anomaly_events(
        daily_df,
        F.coalesce(F.col("flag_zero_pressure_onstream"), F.lit(False)),
        anomaly_type="zero_pressure_onstream",
        severity="warning",
        metric_name="avg_downhole_pressure",
        metric_col="avg_downhole_pressure",
    )

    zero_temp = _select_anomaly_events(
        daily_df,
        F.coalesce(F.col("flag_zero_temp_onstream"), F.lit(False)),
        anomaly_type="zero_temp_onstream",
        severity="warning",
        metric_name="avg_downhole_temperature",
        metric_col="avg_downhole_temperature",
    )

    neg_flag = F.coalesce(F.col("flag_negative_volume"), F.lit(False))
    neg_oil = _select_anomaly_events(
        daily_df,
        neg_flag & (F.col("bore_oil_vol") < 0),
        anomaly_type="negative_volume",
        severity="critical",
        metric_name="bore_oil_vol",
        metric_col="bore_oil_vol",
    )
    neg_gas = _select_anomaly_events(
        daily_df,
        neg_flag & (F.col("bore_gas_vol") < 0),
        anomaly_type="negative_volume",
        severity="critical",
        metric_name="bore_gas_vol",
        metric_col="bore_gas_vol",
    )
    neg_wat = _select_anomaly_events(
        daily_df,
        neg_flag & (F.col("bore_wat_vol") < 0),
        anomaly_type="negative_volume",
        severity="critical",
        metric_name="bore_wat_vol",
        metric_col="bore_wat_vol",
    )

    onstream_gt_24 = _select_anomaly_events(
        daily_df,
        F.coalesce(F.col("flag_onstream_gt_24"), F.lit(False)),
        anomaly_type="onstream_gt_24",
        severity="critical",
        metric_name="on_stream_hrs",
        metric_col="on_stream_hrs",
    )

    # Emit generic invalid_record only if is_invalid is True without a specific invalid flag
    other_invalid = _select_anomaly_events(
        daily_df,
        F.coalesce(F.col("is_invalid"), F.lit(False))
        & ~neg_flag
        & ~F.coalesce(F.col("flag_onstream_gt_24"), F.lit(False)),
        anomaly_type="invalid_record",
        severity="critical",
        metric_name="is_invalid",
        metric_col=None,
    )

    parts = [
        zero_pressure,
        zero_temp,
        neg_oil,
        neg_gas,
        neg_wat,
        onstream_gt_24,
        other_invalid,
    ]
    combined = reduce(lambda a, b: a.unionByName(b), parts)
    return combined.orderBy("dateprd", "npd_well_bore_code", "anomaly_type", "metric_name")


def run_anomaly_detection(
    spark: SparkSession,
    cfg: dict[str, Any] | None = None,
    daily_df: DataFrame | None = None,
) -> tuple[DataFrame, str]:
    """Run anomaly detection and write output Parquet."""
    active_cfg = cfg if cfg is not None else load_config()
    if daily_df is None:
        daily_path = resolve_data_path(VOLVE_DAILY_REL_PATH, active_cfg)
        daily_df = spark.read.parquet(daily_path)

    result_df = detect_anomalies(daily_df)
    output_path = resolve_data_path(OUTPUT_REL_PATH, active_cfg)
    result_df.write.mode("overwrite").parquet(output_path)
    return result_df, output_path


def main() -> None:
    """Standalone entry point for anomaly detection."""
    cfg = load_config()
    spark = get_spark_session(cfg, app_name="volve-anomaly-detection")
    try:
        result_df, output_path = run_anomaly_detection(spark, cfg)
        print(f"Wrote {result_df.count()} rows to {output_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
