"""Sync validated Parquet tables to HDFS or print dry-run plan when storage_backend == 'local'."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from src.common.config import REPO_ROOT, load_config, resolve_data_path
from src.common.spark_session import get_spark_session


def _dir_or_file_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    if path.is_dir():
        return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
    return 0


def build_sync_plan(cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Build list of {table_path, local_path, hdfs_uri, bytes, exists} for all processed tables."""
    contract_path = REPO_ROOT / "config" / "data_contract.yaml"
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    hdfs_cfg = {**cfg, "storage_backend": "hdfs"}

    plan: list[dict[str, Any]] = []
    for rel_path in contract.get("processed", {}):
        local_p = Path(resolve_data_path(rel_path, {**cfg, "storage_backend": "local"}))
        target_uri = (
            resolve_data_path(rel_path, hdfs_cfg)
            if cfg.get("hdfs_uri")
            else None
        )
        size_bytes = _dir_or_file_bytes(local_p)
        plan.append(
            {
                "table_path": rel_path,
                "local_path": str(local_p),
                "hdfs_uri": target_uri,
                "bytes": size_bytes,
                "exists": local_p.exists(),
            }
        )
    return plan


def main() -> None:
    cfg = load_config()
    backend = cfg.get("storage_backend", "local")
    plan = build_sync_plan(cfg)
    total_bytes = sum(item["bytes"] for item in plan)

    if backend == "local":
        print(
            f"storage_backend is 'local' — DRY RUN for {len(plan)} tables "
            f"(total {total_bytes:,} bytes / {total_bytes / (1024 * 1024):.2f} MiB):"
        )
        for item in plan:
            target = item["hdfs_uri"] or "HDFS URI not configured"
            print(f"  [DRY-RUN] {item['table_path']} ({item['bytes']:,} bytes) -> {target}")
        return

    print(f"storage_backend is 'hdfs' — syncing {len(plan)} tables to {cfg['hdfs_uri']}...")
    spark = get_spark_session(cfg, app_name="oilgas-bda-hdfs-sync")
    try:
        for item in plan:
            print(f"  Syncing {item['table_path']} -> {item['hdfs_uri']}...")
            df = spark.read.parquet(item["local_path"])
            df.write.mode("overwrite").parquet(item["hdfs_uri"])
    finally:
        spark.stop()
    print(f"Synced {len(plan)} tables ({total_bytes:,} bytes) to HDFS.")


if __name__ == "__main__":
    main()
