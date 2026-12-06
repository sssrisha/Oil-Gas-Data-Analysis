"""Clean and standardise Equinor Volve production data (Daily & Monthly sheets)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pandas as pd

from src.clean.utils import rename_columns_snake_case
from src.common.config import get_path_builder, resolve_source_path


def _find_volve_xlsx(source_path: Path) -> Path:
    files = sorted(p for p in source_path.rglob("*") if p.is_file() and p.suffix.lower() in (".xlsx", ".xls"))
    if not files:
        raise FileNotFoundError(f"No Excel file found under {source_path}")
    return files[0]


def clean_volve(cfg: dict[str, Any]) -> dict[str, Any]:
    """Clean Volve Daily and Monthly sheets to Parquet and quarantine invalid daily rows."""
    build_path = get_path_builder(cfg)
    xlsx_path = _find_volve_xlsx(resolve_source_path(cfg, "Volve_Production_data"))

    out_dir = Path(build_path("processed_dir", "volve"))
    out_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir = Path(build_path("quarantine_dir"))
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    reports_dir = Path(build_path("reports_dir"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    # --- 1. Daily Production Data ---
    daily_raw = pd.read_excel(xlsx_path, sheet_name="Daily Production Data")
    daily_before = len(daily_raw)
    daily = daily_raw.copy()
    daily.columns = rename_columns_snake_case(list(daily.columns))

    daily["dateprd"] = pd.to_datetime(daily["dateprd"], errors="coerce").dt.date
    daily["npd_well_bore_code"] = daily["npd_well_bore_code"].astype(str)

    daily["is_producer"] = daily["well_type"].eq("OP").fillna(False)
    daily["is_injector"] = daily["well_type"].eq("WI").fillna(False)

    on_stream_gt_0 = daily["on_stream_hrs"].gt(0).fillna(False)
    daily["flag_zero_pressure_onstream"] = daily["avg_downhole_pressure"].eq(0).fillna(False) & on_stream_gt_0
    daily["flag_zero_temp_onstream"] = daily["avg_downhole_temperature"].eq(0).fillna(False) & on_stream_gt_0
    daily["flag_negative_volume"] = (
        daily["bore_oil_vol"].lt(0).fillna(False)
        | daily["bore_gas_vol"].lt(0).fillna(False)
        | daily["bore_wat_vol"].lt(0).fillna(False)
    )
    daily["flag_onstream_gt_24"] = daily["on_stream_hrs"].gt(24).fillna(False)
    daily["is_invalid"] = daily["flag_negative_volume"] | daily["flag_onstream_gt_24"]

    daily_out = out_dir / "daily.parquet"
    daily.to_parquet(daily_out, index=False)

    invalid_df = daily[daily["is_invalid"]].copy()
    quarantine_out = quarantine_dir / "volve_invalid.parquet"
    invalid_df.to_parquet(quarantine_out, index=False)

    # --- 2. Monthly Production Data ---
    monthly_raw = pd.read_excel(xlsx_path, sheet_name="Monthly Production Data")
    monthly_before = len(monthly_raw)
    units_row_raw = monthly_raw.iloc[0].to_dict()
    monthly_units = {
        str(k): (None if pd.isna(v) else str(v)) for k, v in units_row_raw.items()
    }

    monthly = monthly_raw.iloc[1:].copy().reset_index(drop=True)
    if "GI" in monthly.columns:
        monthly = monthly.drop(columns=["GI"])
    monthly.columns = rename_columns_snake_case(list(monthly.columns))

    # Preserve npd_code as string without trailing .0
    npd_num = pd.to_numeric(monthly["npd_code"], errors="coerce")
    monthly["npd_code"] = npd_num.apply(lambda x: None if pd.isna(x) else str(int(x)))

    for int_col in ("year", "month"):
        monthly[int_col] = pd.to_numeric(monthly[int_col], errors="coerce").astype("Int64")
    for flt_col in ("on_stream", "oil", "gas", "water", "wi"):
        monthly[flt_col] = pd.to_numeric(monthly[flt_col], errors="coerce").astype("float64")

    monthly_out = out_dir / "monthly.parquet"
    monthly.to_parquet(monthly_out, index=False)

    # --- 3. Units metadata ---
    units_meta = {
        "source": "Volve_Production_data",
        "file": xlsx_path.name,
        "licence": "Equinor Open Data Licence (credit Equinor; no resale)",
        "monthly_units_row": monthly_units,
        "daily_units": {
            "status": "assumed same, UNVERIFIED",
            "on_stream_hrs": "hrs (assumed same, UNVERIFIED)",
            "bore_oil_vol": "Sm3 (assumed same, UNVERIFIED)",
            "bore_gas_vol": "Sm3 (assumed same, UNVERIFIED)",
            "bore_wat_vol": "Sm3 (assumed same, UNVERIFIED)",
            "bore_wi_vol": "Sm3 (assumed same, UNVERIFIED)",
        },
    }
    units_path = reports_dir / "units_volve.json"
    units_path.write_text(json.dumps(units_meta, indent=2), encoding="utf-8")

    flag_cols = [
        "is_producer",
        "is_injector",
        "flag_zero_pressure_onstream",
        "flag_zero_temp_onstream",
        "flag_negative_volume",
        "flag_onstream_gt_24",
        "is_invalid",
    ]
    return {
        "daily_before": daily_before,
        "daily_after": len(daily),
        "daily_parquet": str(daily_out),
        "quarantine_count": len(invalid_df),
        "quarantine_parquet": str(quarantine_out),
        "daily_flags": {col: int(daily[col].sum()) for col in flag_cols},
        "monthly_before": monthly_before,
        "monthly_after": len(monthly),
        "monthly_parquet": str(monthly_out),
        "units_json": str(units_path),
    }
