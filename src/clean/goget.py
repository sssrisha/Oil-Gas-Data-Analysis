"""Clean and standardise GOGET Excel sheets to Parquet."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd

from src.clean.utils import rename_columns_snake_case
from src.common.config import get_path_builder, resolve_source_path


def _clean_sheet(xlsx_path: Path, sheet_name: str) -> pd.DataFrame:
    df = pd.read_excel(xlsx_path, sheet_name=sheet_name)
    df.columns = rename_columns_snake_case(list(df.columns))
    for id_col in ("unit_id", "project_id"):
        if id_col in df.columns:
            df[id_col] = df[id_col].where(df[id_col].notna(), None).apply(
                lambda x: None if x is None else str(x)
            )
    # Coerce object columns with mixed types (e.g. strings/numbers) safely to string where needed
    for col in df.columns:
        if df[col].dtype == "object":
            df[col] = df[col].where(df[col].notna(), None).apply(
                lambda x: None if x is None else str(x)
            )
    return df


def _latest_by_unit_and_units(
    prod_df: pd.DataFrame, target_units: tuple[str, ...], value_col: str, year_col: str
) -> pd.DataFrame:
    """Select most recent non-future (<=2026) production quantity per unit_id for one unit family."""
    sub = prod_df[
        prod_df["units_converted"].isin(target_units)
        & prod_df["data_year"].notna()
        & (prod_df["data_year"] <= 2026)
        & prod_df["quantity_converted"].notna()
    ].copy()
    sub = sub.sort_values(["unit_id", "data_year"], ascending=[True, False])
    # Take the most recent year per unit_id; if multiple fuel_description rows exist in that same
    # year with the exact same converted unit, sum them within the same unit.
    latest_year = sub.groupby("unit_id", as_index=False)["data_year"].max()
    sub_latest = sub.merge(latest_year, on=["unit_id", "data_year"], how="inner")
    agg = (
        sub_latest.groupby("unit_id", as_index=False)
        .agg(
            **{
                value_col: ("quantity_converted", "sum"),
                year_col: ("data_year", "first"),
            }
        )
    )
    agg[year_col] = agg[year_col].astype("Int64")
    return agg


def clean_goget(cfg: dict[str, Any]) -> dict[str, Any]:
    """Convert GOGET field sheets to Parquet and build gog_fields_map.parquet."""
    build_path = get_path_builder(cfg)
    xlsx_path = resolve_source_path(cfg, "GOGET")
    out_dir = Path(build_path("processed_dir", "goget"))
    out_dir.mkdir(parents=True, exist_ok=True)

    main = _clean_sheet(xlsx_path, "Field-level main data")
    prod = _clean_sheet(xlsx_path, "Field-level production data")
    res = _clean_sheet(xlsx_path, "Field-level reserves data")
    proj_main = _clean_sheet(xlsx_path, "Project-level main data")
    proj_prod = _clean_sheet(xlsx_path, "Project-level production data")
    proj_res = _clean_sheet(xlsx_path, "Project-level reserves data ")

    main_out = out_dir / "field_main.parquet"
    prod_out = out_dir / "field_production.parquet"
    res_out = out_dir / "field_reserves.parquet"
    proj_main_out = out_dir / "project_main.parquet"
    proj_prod_out = out_dir / "project_production.parquet"
    proj_res_out = out_dir / "project_reserves.parquet"

    main.to_parquet(main_out, index=False)
    prod.to_parquet(prod_out, index=False)
    res.to_parquet(res_out, index=False)
    proj_main.to_parquet(proj_main_out, index=False)
    proj_prod.to_parquet(proj_prod_out, index=False)
    proj_res.to_parquet(proj_res_out, index=False)

    # Build map-ready table
    prod_num = prod.copy()
    prod_num["data_year"] = pd.to_numeric(prod_num["data_year"], errors="coerce")
    prod_num["quantity_converted"] = pd.to_numeric(prod_num["quantity_converted"], errors="coerce")

    oil_latest = _latest_by_unit_and_units(
        prod_num, ("million bbl/y",), "oil_million_bbl_per_y", "oil_data_year"
    )
    gas_latest = _latest_by_unit_and_units(
        prod_num, ("million m³/y", "million m3/y"), "gas_million_m3_per_y", "gas_data_year"
    )

    lat = pd.to_numeric(main["latitude"], errors="coerce")
    lon = pd.to_numeric(main["longitude"], errors="coerce")

    map_df = pd.DataFrame(
        {
            "unit_id": main["unit_id"].astype(str),
            "unit_name": main["unit_name"],
            "country_area": main["country_area"],
            "fuel_type": main["fuel_type"],
            "status": main["status"],
            "latitude": lat,
            "longitude": lon,
            "location_accuracy": main["location_accuracy"],
            "onshore_offshore": main["onshore_offshore"],
            "has_valid_coords": (
                lat.notna() & lon.notna() & lat.between(-90, 90) & lon.between(-180, 180)
            ),
        }
    )
    map_df = map_df.merge(oil_latest, on="unit_id", how="left")
    map_df = map_df.merge(gas_latest, on="unit_id", how="left")

    map_out = out_dir / "gog_fields_map.parquet"
    map_df.to_parquet(map_out, index=False)

    return {
        "field_main_rows": len(main),
        "field_main_parquet": str(main_out),
        "field_production_rows": len(prod),
        "field_production_parquet": str(prod_out),
        "field_reserves_rows": len(res),
        "field_reserves_parquet": str(res_out),
        "project_main_rows": len(proj_main),
        "project_main_parquet": str(proj_main_out),
        "project_production_rows": len(proj_prod),
        "project_production_parquet": str(proj_prod_out),
        "project_reserves_rows": len(proj_res),
        "project_reserves_parquet": str(proj_res_out),
        "gog_fields_map_rows": len(map_df),
        "gog_fields_map_valid_coords": int(map_df["has_valid_coords"].sum()),
        "gog_fields_map_with_oil": int(map_df["oil_million_bbl_per_y"].notna().sum()),
        "gog_fields_map_with_gas": int(map_df["gas_million_m3_per_y"].notna().sum()),
        "gog_fields_map_parquet": str(map_out),
    }
