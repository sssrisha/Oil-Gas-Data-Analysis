"""Orchestrate Phase 3 cleaning across all sources and verify Parquet read-backs."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.clean.eia import clean_eia
from src.clean.goget import clean_goget
from src.clean.kaggle import clean_kaggle
from src.clean.volve import clean_volve
from src.common.config import get_path_builder, load_config
from src.common.spark_session import get_spark_session


def main() -> None:
    cfg = load_config()
    build_path = get_path_builder(cfg)
    reports_dir = Path(build_path("reports_dir"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    print("1/4 Cleaning Volve...")
    volve_res = clean_volve(cfg)

    print("2/4 Cleaning GOGET...")
    goget_res = clean_goget(cfg)

    print("3/4 Cleaning Kaggle...")
    kaggle_res = clean_kaggle(cfg)

    print("4/4 Cleaning EIA (PET, NG, SEDS, INTL) with Spark & verifying all Parquet tables...")
    spark = get_spark_session(cfg, app_name="oilgas-bda-clean")
    try:
        eia_res = clean_eia(spark, cfg)

        # Verify every Parquet table by reading it back with Spark
        tables_to_verify: dict[str, str] = {
            "volve_daily": volve_res["daily_parquet"],
            "volve_daily_quarantine": volve_res["quarantine_parquet"],
            "volve_monthly": volve_res["monthly_parquet"],
            "goget_field_main": goget_res["field_main_parquet"],
            "goget_field_production": goget_res["field_production_parquet"],
            "goget_field_reserves": goget_res["field_reserves_parquet"],
            "goget_fields_map": goget_res["gog_fields_map_parquet"],
            "kaggle_oil_gas_1932_2014": kaggle_res["parquet"],
            "eia_pet": eia_res["PET"]["parquet"],
            "eia_ng": eia_res["NG"]["parquet"],
            "eia_seds": eia_res["SEDS"]["parquet"],
            "eia_intl": eia_res["INTL"]["parquet"],
        }

        verified_counts: dict[str, int] = {}
        print("\n--- Spark Parquet Read-Back Verification ---")
        for name, path in tables_to_verify.items():
            cnt = int(spark.read.parquet(path).count())
            verified_counts[name] = cnt
            print(f"  {name}: {cnt:,} rows ({path})")
    finally:
        spark.stop()

    summary: dict[str, Any] = {
        "volve": volve_res,
        "goget": goget_res,
        "kaggle": kaggle_res,
        "eia": eia_res,
        "spark_verified_counts": verified_counts,
    }
    summary_path = reports_dir / "cleaning_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\nCleaning summary written to {summary_path}")


if __name__ == "__main__":
    main()
