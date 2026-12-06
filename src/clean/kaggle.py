"""Clean and standardise Kaggle Oil & Gas 1932-2014 CSV to Parquet."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.clean.utils import rename_columns_snake_case
from src.common.config import get_path_builder, resolve_source_path


def _find_csv(source_path: Path) -> Path:
    if source_path.is_file():
        return source_path
    files = sorted(p for p in source_path.rglob("*") if p.is_file() and p.suffix.lower() == ".csv")
    if not files:
        raise FileNotFoundError(f"No CSV file found under {source_path}")
    return files[0]


def clean_kaggle(cfg: dict[str, Any]) -> dict[str, Any]:
    """Standardise column names to snake_case, keep all nulls/rows, mark units UNVERIFIED."""
    build_path = get_path_builder(cfg)
    csv_path = _find_csv(resolve_source_path(cfg, "Kaggle_OilGas_1932_2014"))
    out_dir = Path(build_path("processed_dir", "kaggle"))
    out_dir.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(csv_path)
    before_rows = len(df)
    df.columns = rename_columns_snake_case(list(df.columns))

    if "iso3numeric" in df.columns:
        df["iso3numeric"] = df["iso3numeric"].apply(
            lambda x: None if pd.isna(x) else str(int(x))
        )
    if "id" in df.columns:
        df["id"] = df["id"].where(df["id"].notna(), None).apply(
            lambda x: None if x is None else str(x)
        )

    table = pa.Table.from_pandas(df, preserve_index=False)
    existing_meta = table.schema.metadata or {}
    new_meta = {
        **existing_meta,
        b"units_status": b"UNVERIFIED",
        b"source_licence": b"UNVERIFIED",
    }
    table = table.replace_schema_metadata(new_meta)

    out_path = out_dir / "oil_gas_1932_2014.parquet"
    pq.write_table(table, out_path)

    return {
        "before_rows": before_rows,
        "after_rows": len(df),
        "columns": int(df.shape[1]),
        "units_status": "UNVERIFIED",
        "parquet": str(out_path),
    }
