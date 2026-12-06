"""Profile all configured raw datasets and write JSON profiles to reports/profile/."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from src.common.config import get_path_builder, load_config, resolve_source_path
from src.common.spark_session import get_spark_session


def _find_files(path: Path, suffixes: tuple[str, ...]) -> list[Path]:
    """Recursively locate files matching suffixes under path (or return [path] if file)."""
    if path.is_file():
        return [path]
    if path.is_dir():
        return sorted(p for p in path.rglob("*") if p.is_file() and p.suffix.lower() in suffixes)
    raise FileNotFoundError(f"Configured source path not found: {path}")


def _to_json_safe(obj: Any) -> Any:
    """Convert pandas/numpy/datetime objects into JSON-serializable Python types."""
    if obj is None or (isinstance(obj, float) and pd.isna(obj)):
        return None
    if isinstance(obj, (pd.Timestamp,)):
        return obj.isoformat()
    if hasattr(obj, "item"):
        return obj.item()
    if isinstance(obj, dict):
        return {str(k): _to_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_json_safe(v) for v in obj]
    return obj


def profile_volve(source_path: Path) -> dict[str, Any]:
    """Profile Volve Daily and Monthly Production Data sheets."""
    files = _find_files(source_path, (".xlsx", ".xls"))
    if not files:
        raise FileNotFoundError(f"No Excel files found under {source_path}")
    xlsx_path = files[0]

    daily = pd.read_excel(xlsx_path, sheet_name="Daily Production Data")
    monthly = pd.read_excel(xlsx_path, sheet_name="Monthly Production Data")

    daily_date = pd.to_datetime(daily["DATEPRD"], errors="coerce")
    daily_grp = []
    for (well, wtype, fkind), grp in daily.groupby(
        ["NPD_WELL_BORE_NAME", "WELL_TYPE", "FLOW_KIND"], dropna=False
    ):
        g_dates = pd.to_datetime(grp["DATEPRD"], errors="coerce")
        daily_grp.append(
            {
                "well": None if pd.isna(well) else str(well),
                "well_type": None if pd.isna(wtype) else str(wtype),
                "flow_kind": None if pd.isna(fkind) else str(fkind),
                "row_count": int(len(grp)),
                "first_date": g_dates.min().strftime("%Y-%m-%d") if g_dates.notna().any() else None,
                "last_date": g_dates.max().strftime("%Y-%m-%d") if g_dates.notna().any() else None,
                "null_bore_oil_vol": int(grp["BORE_OIL_VOL"].isna().sum()),
                "null_avg_downhole_pressure": int(grp["AVG_DOWNHOLE_PRESSURE"].isna().sum()),
            }
        )

    ex_cols = [
        "NPD_WELL_BORE_NAME",
        "DATEPRD",
        "WELL_TYPE",
        "FLOW_KIND",
        "ON_STREAM_HRS",
        "AVG_DOWNHOLE_PRESSURE",
        "AVG_DOWNHOLE_TEMPERATURE",
        "BORE_OIL_VOL",
        "BORE_GAS_VOL",
        "BORE_WAT_VOL",
    ]

    def _examples(mask: pd.Series) -> dict[str, Any]:
        sub = daily.loc[mask, ex_cols]
        return {
            "count": int(mask.sum()),
            "examples": _to_json_safe(sub.head(20).to_dict(orient="records")),
        }

    zero_pt = (daily["AVG_DOWNHOLE_PRESSURE"] == 0) | (daily["AVG_DOWNHOLE_TEMPERATURE"] == 0)
    chk_zero_pt_onstream = _examples(zero_pt & (daily["ON_STREAM_HRS"] > 0))
    chk_zero_pt_offstream = _examples(zero_pt & (daily["ON_STREAM_HRS"] == 0))
    chk_neg_vol = _examples(
        (daily["BORE_WAT_VOL"] < 0)
        | (daily["BORE_OIL_VOL"] < 0)
        | (daily["BORE_GAS_VOL"] < 0)
    )
    chk_onstream_gt24 = _examples(daily["ON_STREAM_HRS"] > 24)
    chk_type_flow_disagree = _examples(
        ((daily["WELL_TYPE"] == "WI") & (daily["FLOW_KIND"] == "production"))
        | ((daily["WELL_TYPE"] == "OP") & (daily["FLOW_KIND"] == "injection"))
    )

    # Monthly sheet analysis
    first_row = _to_json_safe(monthly.iloc[0].to_dict()) if len(monthly) > 0 else {}
    daily_codes = set(daily["NPD_WELL_BORE_CODE"].dropna().astype(int).tolist())
    monthly_codes_raw = pd.to_numeric(monthly["NPDCode"].iloc[1:], errors="coerce").dropna().astype(int)
    monthly_codes = set(monthly_codes_raw.tolist())

    return {
        "file": str(xlsx_path.name),
        "daily": {
            "rows": int(len(daily)),
            "columns": int(daily.shape[1]),
            "dtypes": {col: str(dt) for col, dt in daily.dtypes.items()},
            "null_counts": {col: int(daily[col].isna().sum()) for col in daily.columns},
            "full_row_duplicates": int(daily.duplicated().sum()),
            "duplicate_well_date_keys": int(
                daily.duplicated(subset=["NPD_WELL_BORE_NAME", "DATEPRD"]).sum()
            ),
            "date_min": daily_date.min().strftime("%Y-%m-%d") if daily_date.notna().any() else None,
            "date_max": daily_date.max().strftime("%Y-%m-%d") if daily_date.notna().any() else None,
            "distinct_wells": int(daily["NPD_WELL_BORE_NAME"].nunique(dropna=True)),
            "per_well_type_flow": daily_grp,
            "checks": {
                "zero_pressure_or_temp_onstream_gt_0": chk_zero_pt_onstream,
                "zero_pressure_or_temp_onstream_eq_0": chk_zero_pt_offstream,
                "negative_volumes": chk_neg_vol,
                "on_stream_hrs_gt_24": chk_onstream_gt24,
                "well_type_flow_kind_disagree": chk_type_flow_disagree,
            },
        },
        "monthly": {
            "rows": int(len(monthly)),
            "columns": int(monthly.shape[1]),
            "dtypes": {col: str(dt) for col, dt in monthly.dtypes.items()},
            "null_counts": {col: int(monthly[col].isna().sum()) for col in monthly.columns},
            "full_row_duplicates": int(monthly.duplicated().sum()),
            "units_row_index": 0,
            "units_row": first_row,
            "npd_codes_in_monthly": sorted(monthly_codes),
            "npd_codes_in_daily": sorted(daily_codes),
            "monthly_codes_subset_of_daily": monthly_codes.issubset(daily_codes),
            "monthly_minus_daily_codes": sorted(monthly_codes - daily_codes),
            "daily_minus_monthly_codes": sorted(daily_codes - monthly_codes),
        },
    }


def profile_eia_source(spark: SparkSession, name: str, source_path: Path) -> dict[str, Any]:
    """Profile a single EIA JSON-lines bulk file using Spark."""
    files = _find_files(source_path, (".txt", ".json", ".jsonl"))
    if not files:
        raise FileNotFoundError(f"No JSON-lines files found under {source_path}")

    raw_df = spark.read.json([str(f) for f in files])
    total_lines = raw_df.count()
    df = raw_df.filter(F.col("series_id").isNotNull())
    series_count = df.count()

    freq_counts = [
        {"f": r["f"], "count": int(r["count"])}
        for r in df.groupBy("f").count().orderBy(F.desc("count")).collect()
    ]

    bounds = df.agg(F.min("start").alias("min_start"), F.max("end").alias("max_end")).collect()[0]
    distinct_units = [
        r["units"]
        for r in df.select("units").distinct().orderBy("units").collect()
    ]

    obs_count = df.select(F.explode("data").alias("obs")).count()

    result: dict[str, Any] = {
        "source": name,
        "files": [f.name for f in files],
        "total_json_lines": int(total_lines),
        "series_count": int(series_count),
        "series_by_frequency": freq_counts,
        "min_start": bounds["min_start"],
        "max_end": bounds["max_end"],
        "distinct_units_count": len(distinct_units),
        "distinct_units": distinct_units,
        "total_observations": int(obs_count),
    }

    if name == "INTL":
        parsed = df.withColumn(
            "code_a", F.regexp_extract(F.col("series_id"), r"^INTL\.([^-]+)-([^-]+)-", 1)
        ).withColumn(
            "code_b", F.regexp_extract(F.col("series_id"), r"^INTL\.([^-]+)-([^-]+)-", 2)
        )

        a_rows = (
            parsed.groupBy("code_a")
            .agg(
                F.count("*").alias("count"),
                F.slice(F.collect_set("name"), 1, 3).alias("example_names"),
            )
            .orderBy(F.desc("count"))
            .collect()
        )
        b_rows = (
            parsed.groupBy("code_b")
            .agg(
                F.count("*").alias("count"),
                F.slice(F.collect_set("name"), 1, 3).alias("example_names"),
            )
            .orderBy(F.desc("count"))
            .collect()
        )
        prod_units = (
            df.filter(F.lower(F.col("name")).contains("production"))
            .groupBy("units")
            .count()
            .orderBy(F.desc("count"))
            .collect()
        )
        result["intl_code_a"] = [
            {"code_a": r["code_a"], "count": int(r["count"]), "examples": list(r["example_names"])}
            for r in a_rows
        ]
        result["intl_code_b"] = [
            {"code_b": r["code_b"], "count": int(r["count"]), "examples": list(r["example_names"])}
            for r in b_rows
        ]
        result["intl_production_by_units"] = [
            {"units": r["units"], "count": int(r["count"])} for r in prod_units
        ]

    return result


def profile_goget(source_path: Path) -> dict[str, Any]:
    """Profile GOGET Excel workbook (Field-level main, production, reserves)."""
    files = _find_files(source_path, (".xlsx", ".xls"))
    if not files:
        raise FileNotFoundError(f"No Excel files found under {source_path}")
    xlsx_path = files[0]

    main = pd.read_excel(xlsx_path, sheet_name="Field-level main data")
    prod = pd.read_excel(xlsx_path, sheet_name="Field-level production data")
    res = pd.read_excel(xlsx_path, sheet_name="Field-level reserves data")

    lat = pd.to_numeric(main["Latitude"], errors="coerce")
    lon = pd.to_numeric(main["Longitude"], errors="coerce")
    valid_coords = lat.notna() & lon.notna() & lat.between(-90, 90) & lon.between(-180, 180)

    main_ids = set(main["Unit ID"].dropna().astype(str))
    prod_ids = set(prod["Unit ID"].dropna().astype(str))

    def _vc(series: pd.Series) -> dict[str, int]:
        counts = series.fillna("<NULL>").astype(str).value_counts()
        return {str(k): int(v) for k, v in counts.items()}

    return {
        "file": xlsx_path.name,
        "field_main": {
            "rows": int(len(main)),
            "columns": int(main.shape[1]),
            "null_counts": {col: int(main[col].isna().sum()) for col in main.columns},
            "distinct_unit_id": int(main["Unit ID"].nunique(dropna=True)),
            "distinct_countries": int(main["Country/Area"].nunique(dropna=True)),
            "fuel_type_counts": _vc(main["Fuel type"]),
            "status_counts": _vc(main["Status"]),
            "location_accuracy_counts": _vc(main["Location accuracy"]),
            "onshore_offshore_counts": _vc(main["Onshore/Offshore"]),
            "valid_lat_lon_rows": int(valid_coords.sum()),
        },
        "field_production": {
            "rows": int(len(prod)),
            "columns": int(prod.shape[1]),
            "null_counts": {col: int(prod[col].isna().sum()) for col in prod.columns},
            "distinct_unit_id": int(prod["Unit ID"].nunique(dropna=True)),
            "unit_ids_in_main": len(prod_ids & main_ids),
            "unit_ids_missing_from_main": len(prod_ids - main_ids),
            "data_year_distribution": _vc(prod["Data Year"]),
            "units_converted_distribution": _vc(prod["Units (converted)"]),
        },
        "field_reserves": {
            "rows": int(len(res)),
            "columns": int(res.shape[1]),
            "null_counts": {col: int(res[col].isna().sum()) for col in res.columns},
            "distinct_unit_id": int(res["Unit ID"].nunique(dropna=True)),
            "reserves_classification_counts": _vc(res["Reserves classification"]),
            "data_year_distribution": _vc(res["Data Year"]),
            "units_converted_distribution": _vc(res["Units (converted)"]),
        },
    }


def profile_kaggle(source_path: Path) -> dict[str, Any]:
    """Profile Kaggle Oil & Gas 1932-2014 CSV."""
    files = _find_files(source_path, (".csv",))
    if not files:
        raise FileNotFoundError(f"No CSV files found under {source_path}")
    csv_path = files[0]

    df = pd.read_csv(csv_path)
    df_2014 = df[df["year"] == 2014].dropna(subset=["oil_prod32_14"])
    top5_2014 = (
        df_2014.sort_values("oil_prod32_14", ascending=False)
        .head(5)[["cty_name", "id", "oil_prod32_14"]]
        .to_dict(orient="records")
    )

    return {
        "file": csv_path.name,
        "size_bytes": int(csv_path.stat().st_size),
        "rows": int(len(df)),
        "columns": int(df.shape[1]),
        "null_counts": {col: int(df[col].isna().sum()) for col in df.columns},
        "distinct_cty_name": int(df["cty_name"].nunique(dropna=True)),
        "distinct_id": int(df["id"].nunique(dropna=True)),
        "year_min": int(df["year"].min()),
        "year_max": int(df["year"].max()),
        "non_null_oil_prod32_14": int(df["oil_prod32_14"].notna().sum()),
        "non_null_gas_prod55_14": int(df["gas_prod55_14"].notna().sum()),
        "top5_oil_2014": _to_json_safe(top5_2014),
    }


def main() -> None:
    cfg = load_config()
    build_path = get_path_builder(cfg)
    profile_dir = Path(build_path("reports_dir", "profile"))
    profile_dir.mkdir(parents=True, exist_ok=True)

    # Verify all configured sources exist before profiling
    missing = []
    for src_name in cfg.get("sources", {}):
        p = resolve_source_path(cfg, src_name)
        if not p.exists():
            missing.append(f"{src_name}: {p}")
    if missing:
        raise FileNotFoundError("Missing configured sources:\n" + "\n".join(missing))

    print("Profiling Volve...")
    volve_res = profile_volve(resolve_source_path(cfg, "Volve_Production_data"))
    (profile_dir / "volve.json").write_text(json.dumps(volve_res, indent=2), encoding="utf-8")

    print("Profiling GOGET...")
    goget_res = profile_goget(resolve_source_path(cfg, "GOGET"))
    (profile_dir / "goget.json").write_text(json.dumps(goget_res, indent=2), encoding="utf-8")

    print("Profiling Kaggle...")
    kaggle_res = profile_kaggle(resolve_source_path(cfg, "Kaggle_OilGas_1932_2014"))
    (profile_dir / "kaggle.json").write_text(json.dumps(kaggle_res, indent=2), encoding="utf-8")

    print("Profiling EIA (PET, NG, SEDS, INTL) with Spark...")
    spark = get_spark_session(cfg, app_name="oilgas-bda-profile")
    try:
        for eia_name in ("PET", "NG", "SEDS", "INTL"):
            print(f"  Profiling {eia_name}...")
            eia_res = profile_eia_source(spark, eia_name, resolve_source_path(cfg, eia_name))
            (profile_dir / f"eia_{eia_name.lower()}.json").write_text(
                json.dumps(eia_res, indent=2), encoding="utf-8"
            )
    finally:
        spark.stop()

    print(f"All JSON profiles written to {profile_dir}")


if __name__ == "__main__":
    main()
