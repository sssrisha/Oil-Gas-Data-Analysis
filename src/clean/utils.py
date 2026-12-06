"""Shared cleaning utilities."""

from __future__ import annotations

import re


def to_snake_case(name: str) -> str:
    """Convert a column name to lowercase snake_case."""
    s = str(name).strip()
    s = re.sub(r"\(s\)", "s", s, flags=re.IGNORECASE)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    s = re.sub(r"[^0-9a-zA-Z]+", "_", s)
    s = re.sub(r"_+", "_", s).strip("_").lower()
    return s


def rename_columns_snake_case(columns: list[str]) -> list[str]:
    """Convert a list of column names to unique lowercase snake_case names."""
    seen: dict[str, int] = {}
    out: list[str] = []
    for col in columns:
        base = to_snake_case(col) or "col"
        count = seen.get(base, 0)
        seen[base] = count + 1
        out.append(base if count == 0 else f"{base}_{count}")
    return out
