"""Programmatically generate docs/data_dictionary.md and docs/data_dictionary.json."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DateType, NumericType, TimestampType

from src.common.config import REPO_ROOT, get_path_builder, load_config
from src.common.spark_session import get_spark_session

FLAG_DESCRIPTIONS: dict[str, str] = {
    "is_producer": "True when well_type == 'OP' (oil producer).",
    "is_injector": "True when well_type == 'WI' (water injector).",
    "flag_zero_pressure_onstream": "True when avg_downhole_pressure == 0 and on_stream_hrs > 0.",
    "flag_zero_temp_onstream": "True when avg_downhole_temperature == 0 and on_stream_hrs > 0.",
    "flag_negative_volume": "True when any of bore_oil_vol, bore_gas_vol, or bore_wat_vol < 0.",
    "flag_onstream_gt_24": "True when on_stream_hrs > 24 (physically impossible for a 24h day).",
    "is_invalid": "True when flag_negative_volume OR flag_onstream_gt_24 (copied to quarantine).",
    "has_valid_coords": "True when latitude is in [-90, 90] and longitude is in [-180, 180] (both non-null).",
}


def _discover_parquet_tables(processed_root: Path) -> list[tuple[str, Path]]:
    """Discover Parquet datasets (files or directories containing part-*.parquet)."""
    tables: list[tuple[str, Path]] = []

    def _walk(p: Path) -> None:
        if p.is_file() and p.suffix == ".parquet":
            rel = p.relative_to(REPO_ROOT).as_posix()
            tables.append((rel, p))
            return
        if p.is_dir():
            has_part_files = any(
                f.is_file() and f.name.startswith("part-") and f.suffix == ".parquet"
                for f in p.iterdir()
            )
            has_partitions = any(sub.is_dir() and "=" in sub.name for sub in p.iterdir())
            if p.name.endswith(".parquet") or has_part_files or has_partitions:
                rel = p.relative_to(REPO_ROOT).as_posix()
                tables.append((rel, p))
                return
            for child in sorted(p.iterdir()):
                _walk(child)

    _walk(processed_root)
    return sorted(tables, key=lambda x: x[0])


def _lookup_unit(units_cfg: dict[str, Any], rel_path: str, col_name: str, dtype_str: str) -> str:
    if col_name in FLAG_DESCRIPTIONS:
        return "boolean flag"
    if "volve/daily" in rel_path:
        return str(units_cfg.get("volve_daily", {}).get(col_name, "—"))
    if "volve/monthly" in rel_path:
        return str(units_cfg.get("volve_monthly", {}).get(col_name, "—"))
    if "goget/" in rel_path:
        return str(units_cfg.get("goget", {}).get(col_name, "—"))
    if "kaggle/" in rel_path:
        if any(t in dtype_str for t in ("double", "float", "int", "bigint", "long")):
            return str(units_cfg.get("kaggle", {}).get("_default_numeric", "UNVERIFIED"))
        return "—"
    if "eia" in rel_path:
        return str(units_cfg.get("eia", {}).get(col_name, "—"))
    return "UNVERIFIED"


def _profile_table(
    spark: SparkSession, rel_path: str, abs_path: Path, units_cfg: dict[str, Any]
) -> dict[str, Any]:
    df = spark.read.parquet(str(abs_path))
    row_count = int(df.count())

    # Compute null counts and min/max in a single aggregation pass
    agg_exprs = []
    numeric_or_date_cols = set()
    for field in df.schema.fields:
        c = field.name
        agg_exprs.append(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"__null__{c}"))
        if isinstance(field.dataType, (NumericType, DateType, TimestampType)):
            numeric_or_date_cols.add(c)
            agg_exprs.append(F.min(F.col(c)).cast("string").alias(f"__min__{c}"))
            agg_exprs.append(F.max(F.col(c)).cast("string").alias(f"__max__{c}"))

    stats_row = df.agg(*agg_exprs).collect()[0].asDict() if row_count > 0 else {}

    # Sample up to 3 non-null example values per column from first 500 rows
    sample_rows = df.limit(500).collect()

    columns_meta = []
    for field in df.schema.fields:
        c = field.name
        dtype_str = field.dataType.simpleString()
        null_cnt = int(stats_row.get(f"__null__{c}", 0) or 0)
        null_pct = round((null_cnt / row_count) * 100.0, 2) if row_count > 0 else 0.0
        min_val = stats_row.get(f"__min__{c}") if c in numeric_or_date_cols else None
        max_val = stats_row.get(f"__max__{c}") if c in numeric_or_date_cols else None

        examples: list[str] = []
        for r in sample_rows:
            v = r[c]
            if v is not None:
                s = str(v)
                if s not in examples:
                    examples.append(s[:80])
                if len(examples) == 3:
                    break

        columns_meta.append(
            {
                "name": c,
                "dtype": dtype_str,
                "unit": _lookup_unit(units_cfg, rel_path, c, dtype_str),
                "null_count": null_cnt,
                "null_pct": null_pct,
                "min": min_val,
                "max": max_val,
                "examples": examples,
            }
        )

    notes: list[str] = []
    if "volve/" in rel_path:
        notes.append("Null oil/gas/water volumes belong to water injection rows (F-4, F-5).")
    if "goget/field_reserves" in rel_path:
        notes.append(
            "Reserves classification labels are inconsistent across rows and must NOT be summed."
        )
    if "kaggle/" in rel_path:
        notes.append("Numeric production/value units are UNVERIFIED.")

    return {
        "table_path": rel_path,
        "row_count": row_count,
        "column_count": len(columns_meta),
        "notes": notes,
        "columns": columns_meta,
    }


def main() -> None:
    cfg = load_config()
    build_path = get_path_builder(cfg)
    processed_root = Path(build_path("processed_dir"))
    units_path = REPO_ROOT / "config" / "units.yaml"
    units_cfg = yaml.safe_load(units_path.read_text(encoding="utf-8"))

    tables = _discover_parquet_tables(processed_root)
    docs_dir = REPO_ROOT / "docs"
    docs_dir.mkdir(parents=True, exist_ok=True)

    spark = get_spark_session(cfg, app_name="oilgas-bda-dictionary")
    try:
        dict_tables = []
        for rel_path, abs_path in tables:
            print(f"Documenting {rel_path}...")
            dict_tables.append(_profile_table(spark, rel_path, abs_path, units_cfg))
    finally:
        spark.stop()

    payload = {"flag_definitions": FLAG_DESCRIPTIONS, "tables": dict_tables}
    json_out = docs_dir / "data_dictionary.json"
    json_out.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    # Render Markdown
    lines = [
        "# Data Dictionary (Programmatically Generated)",
        "",
        "Generated from Parquet files under `Data/processed/` via `python -m src.common.build_dictionary`.",
        "",
        "## Flag Column Definitions",
    ]
    for flag, desc in FLAG_DESCRIPTIONS.items():
        lines.append(f"- `{flag}`: {desc}")
    lines.append("")

    for tbl in dict_tables:
        lines.append(f"## `{tbl['table_path']}`")
        lines.append(f"- **Rows:** {tbl['row_count']:,} | **Columns:** {tbl['column_count']}")
        for note in tbl["notes"]:
            lines.append(f"- **Note:** {note}")
        lines.append("")
        lines.append("| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |")
        lines.append("|---|---|---|---:|---:|---|---|---|")
        for col in tbl["columns"]:
            ex_str = ", ".join(f"`{e.replace('|', '/')}`" for e in col["examples"])
            lines.append(
                f"| `{col['name']}` | `{col['dtype']}` | {col['unit']} | "
                f"{col['null_count']:,} | {col['null_pct']}% | "
                f"{col['min'] if col['min'] is not None else '—'} | "
                f"{col['max'] if col['max'] is not None else '—'} | {ex_str} |"
            )
        lines.append("")

    md_out = docs_dir / "data_dictionary.md"
    md_out.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {md_out} and {json_out} ({len(dict_tables)} tables).")


if __name__ == "__main__":
    main()
