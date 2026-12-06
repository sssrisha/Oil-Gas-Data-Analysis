"""Build curated EIA Parquet tables from approved eia_curated_candidates.csv."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.common.config import get_path_builder, load_config
from src.common.spark_session import get_spark_session


def _join_candidates(
    spark: SparkSession,
    eia_parquet_path: str,
    cand_df: DataFrame,
    source_name: str,
    rule_prefix: str,
    frequencies: list[str],
    include_geography: bool = False,
) -> tuple[DataFrame, int]:
    """Filter candidates by source/rule/frequency and join to EIA Parquet observations."""
    sub_cand = (
        cand_df.filter(
            (F.col("source") == source_name)
            & F.col("rule_matched").startswith(rule_prefix)
            & F.col("frequency").isin(frequencies)
        )
        .select("series_id", "frequency")
        .distinct()
    )
    cand_count = int(sub_cand.count())

    obs = spark.read.parquet(eia_parquet_path).filter(F.col("frequency").isin(frequencies))
    joined = obs.join(F.broadcast(sub_cand), on=["series_id", "frequency"], how="inner")

    cols = [
        F.lit(source_name).alias("source"),
        F.col("series_id"),
        F.col("name"),
        F.col("units"),
        *(
            [F.col("geography").cast("string").alias("geography")]
            if include_geography
            else [F.lit(None).cast("string").alias("geography")]
        ),
        F.col("frequency"),
        F.col("period_raw"),
        F.col("period_date"),
        F.col("value"),
    ]
    return joined.select(*cols), cand_count


def main() -> None:
    cfg = load_config()
    build_path = get_path_builder(cfg)
    candidates_csv = build_path("processed_dir", "eia_curated_candidates.csv")
    curated_dir = build_path("processed_dir", "eia_curated")
    reports_dir = Path(build_path("reports_dir"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    spark = get_spark_session(cfg, app_name="oilgas-bda-eia-curated")
    try:
        cand_df = spark.read.option("header", True).csv(candidates_csv)

        # 1. crude_oil_production_intl.parquet (INTL, annual A)
        intl_oil, intl_oil_series = _join_candidates(
            spark,
            build_path("processed_dir", "eia", "intl"),
            cand_df,
            "INTL",
            "(a) crude_oil_prod_intl",
            ["A"],
            include_geography=True,
        )
        intl_oil_out = build_path("processed_dir", "eia_curated", "crude_oil_production_intl.parquet")
        intl_oil.select(
            "series_id", "name", "units", "geography", "frequency", "period_raw", "period_date", "value"
        ).write.mode("overwrite").parquet(intl_oil_out)

        # 2. crude_oil_production_us.parquet (PET, A and M)
        us_oil, us_oil_series = _join_candidates(
            spark,
            build_path("processed_dir", "eia", "pet"),
            cand_df,
            "PET",
            "(a) crude_oil_prod_pet",
            ["A", "M"],
            include_geography=False,
        )
        us_oil_out = build_path("processed_dir", "eia_curated", "crude_oil_production_us.parquet")
        us_oil.select(
            "series_id", "name", "units", "frequency", "period_raw", "period_date", "value"
        ).write.mode("overwrite").parquet(us_oil_out)

        # 3. natural_gas_production.parquet (NG + INTL, A and M)
        ng_prod, ng_prod_series = _join_candidates(
            spark,
            build_path("processed_dir", "eia", "ng"),
            cand_df,
            "NG",
            "(b) natural_gas_prod_ng",
            ["A", "M"],
            include_geography=False,
        )
        intl_gas, intl_gas_series = _join_candidates(
            spark,
            build_path("processed_dir", "eia", "intl"),
            cand_df,
            "INTL",
            "(b) natural_gas_prod_intl",
            ["A", "M"],
            include_geography=True,
        )
        gas_prod_out = build_path("processed_dir", "eia_curated", "natural_gas_production.parquet")
        ng_prod.unionByName(intl_gas).write.mode("overwrite").parquet(gas_prod_out)

        # 4. oil_gas_prices.parquet (PET + NG, A and M)
        pet_price, pet_price_series = _join_candidates(
            spark,
            build_path("processed_dir", "eia", "pet"),
            cand_df,
            "PET",
            "(c) crude_oil_price_pet",
            ["A", "M"],
            include_geography=False,
        )
        ng_price, ng_price_series = _join_candidates(
            spark,
            build_path("processed_dir", "eia", "ng"),
            cand_df,
            "NG",
            "(c) natural_gas_price_ng",
            ["A", "M"],
            include_geography=False,
        )
        prices_out = build_path("processed_dir", "eia_curated", "oil_gas_prices.parquet")
        pet_price.unionByName(ng_price).select(
            "source", "series_id", "name", "units", "frequency", "period_raw", "period_date", "value"
        ).write.mode("overwrite").parquet(prices_out)

        # Verify read-backs
        outputs = {
            "crude_oil_production_intl.parquet": {
                "path": intl_oil_out,
                "series_count": intl_oil_series,
                "rows": int(spark.read.parquet(intl_oil_out).count()),
            },
            "crude_oil_production_us.parquet": {
                "path": us_oil_out,
                "series_count": us_oil_series,
                "rows": int(spark.read.parquet(us_oil_out).count()),
            },
            "natural_gas_production.parquet": {
                "path": gas_prod_out,
                "series_count": ng_prod_series + intl_gas_series,
                "rows": int(spark.read.parquet(gas_prod_out).count()),
            },
            "oil_gas_prices.parquet": {
                "path": prices_out,
                "series_count": pet_price_series + ng_price_series,
                "rows": int(spark.read.parquet(prices_out).count()),
            },
        }

        print("--- Curated EIA Spark Read-Back Counts ---")
        for name, info in outputs.items():
            print(f"  {name}: {info['rows']:,} rows from {info['series_count']:,} series")
    finally:
        spark.stop()

    (reports_dir / "eia_curation_summary.json").write_text(
        json.dumps(outputs, indent=2), encoding="utf-8"
    )


if __name__ == "__main__":
    main()
