"""Production analysis calculations: yearly Volve totals and country-level summaries."""

from __future__ import annotations

from functools import reduce
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.common.config import load_config, resolve_data_path
from src.common.spark_session import get_spark_session

VOLVE_DAILY_REL_PATH = "Data/processed/volve/daily.parquet"
GOGET_MAP_REL_PATH = "Data/processed/goget/gog_fields_map.parquet"
EIA_OIL_INTL_REL_PATH = "Data/processed/eia_curated/crude_oil_production_intl.parquet"
EIA_GAS_REL_PATH = "Data/processed/eia_curated/natural_gas_production.parquet"

PRODUCTION_BY_YEAR_REL_PATH = "Data/analytics/production_by_year.parquet"
COUNTRY_SUMMARY_REL_PATH = "Data/analytics/country_production_summary.parquet"

VOLVE_VOLUME_UNITS = "Sm3 (assumed, UNVERIFIED)"
OIL_UNIT = "million bbl/y"
GAS_UNIT = "million m3/y"

# 1 cubic foot = 0.028316846592 cubic meters
BCF_TO_MILLION_M3 = 28.316846592
MMCF_TO_MILLION_M3 = 0.028316846592
TBPD_TO_MILLION_BBL_PER_Y = 0.365


def compute_production_by_year(daily_df: DataFrame) -> DataFrame:
    """Compute yearly oil and gas production totals from Volve daily records.

    Excludes invalid records (is_invalid == True), keeps oil and gas separate,
    ignores null production measurements rather than imputing zero, and marks
    assumed Volve volume units as UNVERIFIED.
    """
    valid_df = daily_df.filter(~F.coalesce(F.col("is_invalid"), F.lit(False)))

    oil_df = (
        valid_df.filter(F.col("bore_oil_vol").isNotNull())
        .withColumn("year", F.year(F.col("dateprd")).cast(T.IntegerType()))
        .groupBy("year")
        .agg(
            F.sum("bore_oil_vol").cast(T.DoubleType()).alias("total_volume"),
            F.count(F.lit(1)).cast(T.LongType()).alias("record_count"),
        )
        .select(
            F.lit("volve").cast(T.StringType()).alias("source"),
            F.col("year"),
            F.lit("oil").cast(T.StringType()).alias("commodity"),
            F.col("total_volume"),
            F.lit(VOLVE_VOLUME_UNITS).cast(T.StringType()).alias("units"),
            F.col("record_count"),
        )
    )

    gas_df = (
        valid_df.filter(F.col("bore_gas_vol").isNotNull())
        .withColumn("year", F.year(F.col("dateprd")).cast(T.IntegerType()))
        .groupBy("year")
        .agg(
            F.sum("bore_gas_vol").cast(T.DoubleType()).alias("total_volume"),
            F.count(F.lit(1)).cast(T.LongType()).alias("record_count"),
        )
        .select(
            F.lit("volve").cast(T.StringType()).alias("source"),
            F.col("year"),
            F.lit("gas").cast(T.StringType()).alias("commodity"),
            F.col("total_volume"),
            F.lit(VOLVE_VOLUME_UNITS).cast(T.StringType()).alias("units"),
            F.col("record_count"),
        )
    )

    return oil_df.unionByName(gas_df).orderBy("year", "commodity")


def _latest_by_window(
    df: DataFrame,
    partition_cols: list[str],
    year_col: str,
) -> DataFrame:
    """Keep only the latest year row per partition."""
    win = Window.partitionBy(*partition_cols).orderBy(F.desc(year_col))
    return (
        df.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def compute_country_production_summary(
    goget_map_df: DataFrame | None = None,
    eia_oil_intl_df: DataFrame | None = None,
    eia_gas_df: DataFrame | None = None,
) -> DataFrame:
    """Build country_production_summary from processed GOGET and EIA datasets.

    Keeps oil in 'million bbl/y' and gas in 'million m3/y' as separate
    commodities and never sums across incompatible units.
    """
    parts: list[DataFrame] = []

    if goget_map_df is not None:
        goget_oil = (
            goget_map_df.filter(
                F.col("country_area").isNotNull()
                & F.col("oil_million_bbl_per_y").isNotNull()
                & F.col("oil_data_year").isNotNull()
            )
            .groupBy("country_area", "oil_data_year")
            .agg(
                F.sum("oil_million_bbl_per_y")
                .cast(T.DoubleType())
                .alias("latest_value")
            )
        )
        goget_oil = _latest_by_window(goget_oil, ["country_area"], "oil_data_year").select(
            F.col("country_area").cast(T.StringType()).alias("country_name"),
            F.lit(None).cast(T.StringType()).alias("geography"),
            F.lit("goget").cast(T.StringType()).alias("source"),
            F.lit("oil").cast(T.StringType()).alias("commodity"),
            F.col("oil_data_year").cast(T.IntegerType()).alias("latest_year"),
            F.col("latest_value"),
            F.lit(OIL_UNIT).cast(T.StringType()).alias("units"),
        )
        parts.append(goget_oil)

        goget_gas = (
            goget_map_df.filter(
                F.col("country_area").isNotNull()
                & F.col("gas_million_m3_per_y").isNotNull()
                & F.col("gas_data_year").isNotNull()
            )
            .groupBy("country_area", "gas_data_year")
            .agg(
                F.sum("gas_million_m3_per_y")
                .cast(T.DoubleType())
                .alias("latest_value")
            )
        )
        goget_gas = _latest_by_window(goget_gas, ["country_area"], "gas_data_year").select(
            F.col("country_area").cast(T.StringType()).alias("country_name"),
            F.lit(None).cast(T.StringType()).alias("geography"),
            F.lit("goget").cast(T.StringType()).alias("source"),
            F.lit("gas").cast(T.StringType()).alias("commodity"),
            F.col("gas_data_year").cast(T.IntegerType()).alias("latest_year"),
            F.col("latest_value"),
            F.lit(GAS_UNIT).cast(T.StringType()).alias("units"),
        )
        parts.append(goget_gas)

    if eia_oil_intl_df is not None:
        eia_oil = (
            eia_oil_intl_df.filter(
                F.col("geography").isNotNull()
                & F.col("value").isNotNull()
                & F.col("period_date").isNotNull()
                & (F.lower(F.col("units")) == "thousand barrels per day")
            )
            .withColumn("year", F.year(F.col("period_date")).cast(T.IntegerType()))
            .withColumn("val_mbbl_y", F.col("value") * F.lit(TBPD_TO_MILLION_BBL_PER_Y))
            .groupBy("geography", "year")
            .agg(F.sum("val_mbbl_y").cast(T.DoubleType()).alias("latest_value"))
        )
        eia_oil = _latest_by_window(eia_oil, ["geography"], "year").select(
            F.lit(None).cast(T.StringType()).alias("country_name"),
            F.col("geography").cast(T.StringType()).alias("geography"),
            F.lit("eia_intl").cast(T.StringType()).alias("source"),
            F.lit("oil").cast(T.StringType()).alias("commodity"),
            F.col("year").alias("latest_year"),
            F.col("latest_value"),
            F.lit(OIL_UNIT).cast(T.StringType()).alias("units"),
        )
        parts.append(eia_oil)

    if eia_gas_df is not None:
        unit_lower = F.lower(F.col("units"))
        converted_gas = (
            eia_gas_df.filter(
                F.col("geography").isNotNull()
                & F.col("value").isNotNull()
                & F.col("period_date").isNotNull()
            )
            .withColumn(
                "val_mm3_y",
                F.when(unit_lower == "billion cubic meters", F.col("value") * F.lit(1000.0))
                .when(
                    unit_lower == "billion cubic feet",
                    F.col("value") * F.lit(BCF_TO_MILLION_M3),
                )
                .when(
                    unit_lower == "million cubic feet",
                    F.col("value") * F.lit(MMCF_TO_MILLION_M3),
                )
                .otherwise(F.lit(None).cast(T.DoubleType())),
            )
            .filter(F.col("val_mm3_y").isNotNull())
            .withColumn("year", F.year(F.col("period_date")).cast(T.IntegerType()))
            .groupBy("geography", "year")
            .agg(F.sum("val_mm3_y").cast(T.DoubleType()).alias("latest_value"))
        )
        eia_gas = _latest_by_window(converted_gas, ["geography"], "year").select(
            F.lit(None).cast(T.StringType()).alias("country_name"),
            F.col("geography").cast(T.StringType()).alias("geography"),
            F.lit("eia_ng").cast(T.StringType()).alias("source"),
            F.lit("gas").cast(T.StringType()).alias("commodity"),
            F.col("year").alias("latest_year"),
            F.col("latest_value"),
            F.lit(GAS_UNIT).cast(T.StringType()).alias("units"),
        )
        parts.append(eia_gas)

    if not parts:
        raise ValueError(
            "At least one of GOGET or EIA DataFrames must be provided to compute "
            "country_production_summary."
        )

    return reduce(lambda a, b: a.unionByName(b), parts).orderBy(
        "source", "commodity", "country_name", "geography"
    )


def run_production_analysis(
    spark: SparkSession,
    cfg: dict[str, Any] | None = None,
    daily_df: DataFrame | None = None,
) -> tuple[DataFrame, str]:
    """Run yearly production analysis and write output Parquet."""
    active_cfg = cfg if cfg is not None else load_config()
    if daily_df is None:
        daily_path = resolve_data_path(VOLVE_DAILY_REL_PATH, active_cfg)
        daily_df = spark.read.parquet(daily_path)

    result_df = compute_production_by_year(daily_df)
    output_path = resolve_data_path(PRODUCTION_BY_YEAR_REL_PATH, active_cfg)
    result_df.write.mode("overwrite").parquet(output_path)
    return result_df, output_path


def run_country_production_summary(
    spark: SparkSession,
    cfg: dict[str, Any] | None = None,
    goget_map_df: DataFrame | None = None,
    eia_oil_intl_df: DataFrame | None = None,
    eia_gas_df: DataFrame | None = None,
) -> tuple[DataFrame, str]:
    """Run country-level production summary and write output Parquet."""
    active_cfg = cfg if cfg is not None else load_config()
    if goget_map_df is None:
        goget_map_df = spark.read.parquet(resolve_data_path(GOGET_MAP_REL_PATH, active_cfg))
    if eia_oil_intl_df is None:
        eia_oil_intl_df = spark.read.parquet(
            resolve_data_path(EIA_OIL_INTL_REL_PATH, active_cfg)
        )
    if eia_gas_df is None:
        eia_gas_df = spark.read.parquet(resolve_data_path(EIA_GAS_REL_PATH, active_cfg))

    result_df = compute_country_production_summary(
        goget_map_df=goget_map_df,
        eia_oil_intl_df=eia_oil_intl_df,
        eia_gas_df=eia_gas_df,
    )
    output_path = resolve_data_path(COUNTRY_SUMMARY_REL_PATH, active_cfg)
    result_df.write.mode("overwrite").parquet(output_path)
    return result_df, output_path


def main() -> None:
    """Standalone entry point for production analysis."""
    cfg = load_config()
    spark = get_spark_session(cfg, app_name="oilgas-production-analysis")
    try:
        prod_df, prod_out = run_production_analysis(spark, cfg)
        print(f"Wrote {prod_df.count()} rows to {prod_out}")
        country_df, country_out = run_country_production_summary(spark, cfg)
        print(f"Wrote {country_df.count()} rows to {country_out}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
