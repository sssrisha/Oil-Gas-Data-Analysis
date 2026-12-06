"""Unit tests for Phase 5 storage layer (config paths, hdfs_sync dry-run, mongo_catalogue)."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.common.config import REPO_ROOT, load_config, resolve_data_path
from src.storage.hdfs_sync import build_sync_plan, main as hdfs_sync_main
from src.storage.mongo_catalogue import build_catalogue_documents


def test_storage_backend_defaults_to_local_and_requires_hdfs_uri(tmp_path: Path) -> None:
    config_path = tmp_path / "config.yaml"
    config_path.write_text("mongodb: {}\n", encoding="utf-8")
    assert load_config(config_path)["storage_backend"] == "local"

    config_path.write_text("storage_backend: hdfs\nhdfs_uri: ''\n", encoding="utf-8")
    with pytest.raises(ValueError, match="hdfs_uri must be non-empty"):
        load_config(config_path)


def test_resolve_data_path_local_vs_hdfs() -> None:
    cfg = load_config()
    local_cfg = {**cfg, "storage_backend": "local"}
    hdfs_cfg = {**cfg, "storage_backend": "hdfs", "hdfs_uri": "hdfs://localhost:9000/oilgas-bda"}

    local_path = resolve_data_path("Data/processed/volve/daily.parquet", local_cfg)
    assert Path(local_path) == (REPO_ROOT / "Data/processed/volve/daily.parquet").resolve()

    hdfs_path = resolve_data_path("Data/processed/volve/daily.parquet", hdfs_cfg)
    assert hdfs_path == "hdfs://localhost:9000/oilgas-bda/Data/processed/volve/daily.parquet"


def test_catalogue_documents_all_18_tables_and_licences() -> None:
    cfg = load_config()
    docs = build_catalogue_documents(cfg)
    assert len(docs) == 18

    required_keys = {
        "table_id",
        "source",
        "raw_file",
        "licence",
        "citation",
        "storage_backend",
        "resolved_path",
        "row_count",
        "column_count",
        "columns",
        "updated_at",
    }
    by_id = {}
    for doc in docs:
        assert required_keys.issubset(doc.keys())
        assert doc["row_count"] > 0
        assert len(doc["columns"]) == doc["column_count"]
        by_id[doc["table_id"]] = doc

    assert by_id["Data/processed/volve/daily.parquet"]["licence"] == "Equinor Open Data Licence"
    assert by_id["Data/processed/goget/field_main.parquet"]["licence"] == "CC BY 4.0"
    assert "modified" in by_id["Data/processed/goget/field_main.parquet"]["citation"]
    assert by_id["Data/processed/eia_curated/oil_gas_prices.parquet"]["licence"] == "U.S. EIA Open Data"
    assert by_id["Data/processed/kaggle/oil_gas_1932_2014.parquet"]["licence"] == "UNVERIFIED"


def test_hdfs_sync_dry_run(capsys) -> None:
    cfg = load_config()
    assert cfg["storage_backend"] == "local"
    assert cfg["hdfs_uri"] == ""
    plan = build_sync_plan(cfg)
    assert len(plan) == 18
    assert all(item["exists"] for item in plan)
    assert all(item["bytes"] > 0 for item in plan)
    assert all(item["hdfs_uri"] is None for item in plan)

    hdfs_sync_main()
    captured = capsys.readouterr()
    assert "DRY RUN for 18 tables" in captured.out
    assert "[DRY-RUN] Data/processed/volve/daily.parquet" in captured.out
    assert "HDFS URI not configured" in captured.out
