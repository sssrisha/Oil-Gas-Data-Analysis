"""Clean and explode EIA bulk JSON-lines datasets (PET, NG, SEDS, INTL) with Spark."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F

from src.common.config import get_path_builder, resolve_source_path


def _find_eia_files(source_path: Path) -> list[str]:
    files = sorted(
        str(p)
        for p in source_path.rglob("*")
        if p.is_file() and p.suffix.lower() in (".txt", ".json", ".jsonl")
    )
    if not files:
        raise FileNotFoundError(f"No EIA JSON-lines files found under {source_path}")
    return files


def _parse_period_date(col_name: str = "period_raw") -> F.Column:
    p = F.col(col_name)
    q_month = F.lpad(((F.substring(p, 6, 1).cast("int") - 1) * 3 + 1).cast("string"), 2, "0")
    q_date = F.to_date(F.concat(F.substring(p, 1, 4), F.lit("-"), q_month, F.lit("-01")), "yyyy-MM-dd")
    return (
        F.when(p.rlike(r"^\d{4}$"), F.to_date(F.concat(p, F.lit("-01-01")), "yyyy-MM-dd"))
        .when(p.rlike(r"^\d{6}$"), F.to_date(p, "yyyyMM"))
        .when(p.rlike(r"^\d{8}$"), F.to_date(p, "yyyyMMdd"))
        .when(p.rlike(r"^\d{4}Q[1-4]$"), q_date)
        .otherwise(F.lit(None).cast("date"))
    )


def _select_candidates(src_name: str, series_df: DataFrame) -> DataFrame | None:
    """Apply explicit name + units rules to extract candidate curated series."""
    lname = F.lower(F.col("name"))
    lunits = F.lower(F.trim(F.col("units")))

    if src_name == "PET":
        rule = (
            F.when(
                lname.contains("crude oil")
                & lname.contains("production")
                & lunits.isin("thousand barrels per day", "thousand barrels")
                & F.col("f").isin("A", "M"),
                F.lit("(a) crude_oil_prod_pet: name contains 'crude oil' & 'production', units in ('thousand barrels per day', 'thousand barrels'), f in ('A','M')"),
            )
            .when(
                lname.contains("crude oil")
                & lname.contains("price")
                & (lunits == "dollars per barrel")
                & F.col("f").isin("A", "M"),
                F.lit("(c) crude_oil_price_pet: name contains 'crude oil' & 'price', units=='dollars per barrel', f in ('A','M')"),
            )
        )
    elif src_name == "NG":
        rule = (
            F.when(
                lname.contains("natural gas")
                & (
                    lname.contains("marketed production")
                    | lname.contains("dry production")
                    | lname.contains("gross withdrawals")
                )
                & lunits.isin("million cubic feet", "billion cubic feet")
                & F.col("f").isin("A", "M"),
                F.lit("(b) natural_gas_prod_ng: name contains 'natural gas' & ('marketed production'|'dry production'|'gross withdrawals'), units in ('million cubic feet','billion cubic feet'), f in ('A','M')"),
            )
            .when(
                lname.contains("natural gas")
                & lname.contains("price")
                & lunits.isin("dollars per thousand cubic feet", "dollars per million btu")
                & F.col("f").isin("A", "M"),
                F.lit("(c) natural_gas_price_ng: name contains 'natural gas' & 'price', units in ('dollars per thousand cubic feet','dollars per million btu'), f in ('A','M')"),
            )
        )
    elif src_name == "INTL":
        rule = (
            F.when(
                lname.contains("crude oil")
                & lname.contains("production")
                & (lunits == "thousand barrels per day")
                & F.col("f").isin("A", "M"),
                F.lit("(a) crude_oil_prod_intl: name contains 'crude oil' & 'production', units=='thousand barrels per day', f in ('A','M')"),
            )
            .when(
                lname.contains("dry natural gas production")
                & lunits.isin("billion cubic feet", "billion cubic meters")
                & F.col("f").isin("A", "M"),
                F.lit("(b) natural_gas_prod_intl: name contains 'dry natural gas production', units in ('billion cubic feet','billion cubic meters'), f in ('A','M')"),
            )
        )
    else:
        return None

    return (
        series_df.withColumn("rule_matched", rule)
        .filter(F.col("rule_matched").isNotNull())
        .select(
            F.lit(src_name).alias("source"),
            F.col("series_id"),
            F.col("name"),
            F.col("units"),
            F.col("f").alias("frequency"),
            F.col("start"),
            F.col("end"),
            F.size("data").alias("observation_count"),
            F.col("rule_matched"),
        )
    )


def clean_eia(spark: SparkSession, cfg: dict[str, Any]) -> dict[str, Any]:
    """Explode EIA JSON-lines into frequency-partitioned Parquet and export curated candidates."""
    build_path = get_path_builder(cfg)
    results: dict[str, Any] = {}
    candidate_frames: list[pd.DataFrame] = []

    for src_name in ("PET", "NG", "SEDS", "INTL"):
        files = _find_eia_files(resolve_source_path(cfg, src_name))
        raw_df = spark.read.json(files)
        series_df = raw_df.filter(F.col("series_id").isNotNull() & F.col("data").isNotNull())

        cand_df = _select_candidates(src_name, series_df)
        if cand_df is not None:
            candidate_frames.append(cand_df.toPandas())

        exploded = series_df.select(
            F.col("series_id"),
            F.col("name"),
            F.col("units"),
            F.col("f").alias("frequency"),
            *( [F.col("geography")] if src_name == "INTL" else [] ),
            F.explode("data").alias("obs"),
        )

        cleaned = (
            exploded.withColumn("period_raw", F.col("obs").getItem(0).cast("string"))
            .withColumn("period_date", _parse_period_date("period_raw"))
            .withColumn("value", F.expr("try_cast(obs[1] as double)"))
            .drop("obs")
        )

        out_path = build_path("processed_dir", "eia", src_name.lower())
        cleaned.write.mode("overwrite").partitionBy("frequency").parquet(out_path)

        results[src_name] = {
            "parquet": out_path,
            "series_count": int(series_df.count()),
        }

    candidates_all = pd.concat(candidate_frames, ignore_index=True) if candidate_frames else pd.DataFrame()
    candidates_path = Path(build_path("processed_dir", "eia_curated_candidates.csv"))
    candidates_path.parent.mkdir(parents=True, exist_ok=True)
    candidates_all.to_csv(candidates_path, index=False)

    results["candidates_csv"] = str(candidates_path)
    results["candidates_count"] = int(len(candidates_all))
    return results
