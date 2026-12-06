"""Build and upsert the dataset catalogue into MongoDB with local JSON fallback."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from src.common.config import REPO_ROOT, get_path_builder, load_config, resolve_data_path


def _source_metadata(table_path: str) -> dict[str, str]:
    """Return verified source name, raw file, licence, and citation from RESEARCH.md."""
    if table_path.startswith("Data/processed/volve/"):
        return {
            "source": "Volve_Production_data",
            "raw_file": "Volve production data.xlsx",
            "licence": "Equinor Open Data Licence",
            "citation": "Equinor Volve Field Data (Equinor Open Data Licence; credit Equinor; no resale; data provided as-is).",
        }
    if table_path.startswith("Data/processed/goget/"):
        return {
            "source": "GOGET",
            "raw_file": "Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx",
            "licence": "CC BY 4.0",
            "citation": "Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release (CC BY 4.0: https://creativecommons.org/licenses/by/4.0/; state that the data was modified).",
        }
    if table_path.startswith("Data/processed/kaggle/"):
        return {
            "source": "Kaggle_OilGas_1932_2014",
            "raw_file": "Oil and Gas 1932-2014.csv",
            "licence": "UNVERIFIED",
            "citation": "Kaggle Oil and Gas 1932-2014 CSV (source page, author, and licence UNVERIFIED).",
        }
    if table_path.startswith("Data/processed/eia"):
        return {
            "source": "EIA",
            "raw_file": "PET.txt / NG.txt / SEDS.txt / INTL.txt",
            "licence": "U.S. EIA Open Data",
            "citation": "U.S. Energy Information Administration (EIA).",
        }
    return {
        "source": "UNKNOWN",
        "raw_file": "UNKNOWN",
        "licence": "UNVERIFIED",
        "citation": "UNVERIFIED",
    }


def build_catalogue_documents(cfg: dict[str, Any]) -> list[dict[str, Any]]:
    """Build dataset catalogue documents for all processed tables from docs/data_dictionary.json."""
    dict_path = REPO_ROOT / "docs" / "data_dictionary.json"
    dictionary = json.loads(dict_path.read_text(encoding="utf-8"))
    flag_defs = dictionary.get("flag_definitions", {})
    now_iso = datetime.now(timezone.utc).isoformat()

    docs: list[dict[str, Any]] = []
    for tbl in dictionary.get("tables", []):
        table_path = tbl["table_path"]
        meta = _source_metadata(table_path)
        col_names = {c["name"] for c in tbl["columns"]}
        relevant_flags = {k: v for k, v in flag_defs.items() if k in col_names}

        docs.append(
            {
                "table_id": table_path,
                "source": meta["source"],
                "raw_file": meta["raw_file"],
                "licence": meta["licence"],
                "citation": meta["citation"],
                "storage_backend": cfg.get("storage_backend", "local"),
                "resolved_path": resolve_data_path(table_path, cfg),
                "row_count": tbl["row_count"],
                "column_count": tbl["column_count"],
                "notes": tbl.get("notes", []),
                "flag_definitions": relevant_flags,
                "columns": tbl["columns"],
                "updated_at": now_iso,
            }
        )
    return docs


def upsert_catalogue(cfg: dict[str, Any], docs: list[dict[str, Any]]) -> bool:
    """Always write reports/dataset_catalogue.json; upsert into MongoDB if reachable."""
    build_path = get_path_builder(cfg)
    fallback_path = Path(build_path("reports_dir", "dataset_catalogue.json"))
    fallback_path.parent.mkdir(parents=True, exist_ok=True)
    fallback_path.write_text(json.dumps(docs, indent=2), encoding="utf-8")

    mongo_cfg = cfg.get("mongodb", {})
    uri = mongo_cfg.get("uri", "mongodb://localhost:27017")
    db_name = mongo_cfg.get("database", "oilgas_bda")
    coll_name = mongo_cfg.get("collection", "dataset_catalogue")

    client: MongoClient | None = None
    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=2000)
        client.admin.command("ping")
        coll = client[db_name][coll_name]
        for doc in docs:
            coll.update_one({"table_id": doc["table_id"]}, {"$set": doc}, upsert=True)
        print(f"Upserted {len(docs)} documents into MongoDB {db_name}.{coll_name} and saved {fallback_path}")
        return True
    except (PyMongoError, Exception):
        print(f"MongoDB offline — saved {fallback_path} fallback ({len(docs)} documents)")
        return False
    finally:
        if client is not None:
            client.close()


def main() -> None:
    cfg = load_config()
    docs = build_catalogue_documents(cfg)
    upsert_catalogue(cfg, docs)


if __name__ == "__main__":
    main()
