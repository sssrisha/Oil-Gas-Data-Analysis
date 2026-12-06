# Storage Report (Phase 5)

## Configuration & Path Resolution
- **Default backend:** `storage_backend: local` in `config/config.yaml`
- **HDFS target URI:** `hdfs://localhost:9000/oilgas-bda` (activated when `storage_backend: hdfs`)
- **MongoDB target:** `mongodb://localhost:27017`, database `oilgas_bda`, collection `dataset_catalogue`
- **Path resolver:** `resolve_data_path(relative_subpath, cfg)` in `src/common/config.py`

## HDFS Sync Verification (`python -m src.storage.hdfs_sync`)
Executed in `local` dry-run mode across all **18** validated Parquet tables under `Data/processed/`:
- **Total tables:** 18
- **Total Parquet size:** 117,497,282 bytes (112.05 MB)

## MongoDB Dataset Catalogue (`python -m src.storage.mongo_catalogue`)
- **Documents built:** 18 (from `docs/data_dictionary.json` + source/licence/citation metadata from `RESEARCH.md`)
- **MongoDB status:** Offline locally (`mongodb://localhost:27017` not running)
- **Fallback saved:** `reports/dataset_catalogue.json` (18 documents, exited cleanly with code 0)

## Unit Tests (`python -m pytest tests/test_storage.py -v`)
- **Result:** 3 passed in 0.77s (`test_resolve_data_path_local_vs_hdfs`, `test_catalogue_documents_all_18_tables_and_licences`, `test_hdfs_sync_dry_run`)
