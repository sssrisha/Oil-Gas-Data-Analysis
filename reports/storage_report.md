# Storage and Dashboard Verification

## Phase 5: Storage Layer

- `storage_backend` defaults to `local`; `hdfs_uri` is empty until an HDFS target is configured.
- HDFS mode requires a non-empty `hdfs_uri`. The local dry run reports the 18 configured Parquet tables without attempting a write.
- MongoDB configuration: `mongodb://localhost:27017`, database `oilgas_bda`, collection `dataset_catalogue`.
- Catalogue documents are built from `docs/data_dictionary.json` and source/licence notes in `RESEARCH.md`.
- The catalogue command completed with MongoDB offline and wrote the JSON fallback at `reports/dataset_catalogue.json` (18 documents).
- HDFS dry-run measured 18 tables totaling 117,497,282 bytes (112.05 MiB). No HDFS write was attempted because the backend is `local` and `hdfs_uri` is unset.
- Storage tests: 4 passed.

## Phase 8: Streamlit and Plotly Dashboard

- The six-page dashboard passed the requested AST syntax check.
- Streamlit launched with the configured project virtual environment and returned HTTP 200 on `http://127.0.0.1:8501/`.
- The dashboard's required GOGET map table and Volve daily/quarantine tables exist.
- `Data/analytics/anomaly_flags.parquet` and `Data/analytics/anomaly_summary.parquet` were not present at verification time. The dashboard therefore uses its Volve operational-flags and quarantine fallback.
- EIA charts are separated by units and frequency; Kaggle oil and gas metrics are charted separately and their units remain marked UNVERIFIED.

## Data handling notes

- **Invalid values:** Volve rows flagged for negative oil/gas/water volumes or on-stream hours above 24 remain in the daily table and are copied to the quarantine table.
- **Missing values:** Missing measurements are retained; they are not imputed or deleted by the dashboard.
- **Genuine extreme values:** The dashboard does not remove extremes. An operational flag or extreme value is not by itself treated as proof of failure.

## Files and commands

Updated files: `config/config.yaml`, `src/common/config.py`, `src/storage/hdfs_sync.py`, `src/storage/mongo_catalogue.py`, `tests/test_storage.py`, `PLAN.md`, and this report. `src/storage/__init__.py`, `.streamlit/config.toml`, and `app.py` were inspected and needed no changes. The catalogue output was refreshed at `reports/dataset_catalogue.json`.

Run from the repository root:

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_storage.py
.\.venv\Scripts\python.exe -m src.storage.hdfs_sync
.\.venv\Scripts\python.exe -m src.storage.mongo_catalogue
.\.venv\Scripts\python.exe -c "import ast; ast.parse(open('app.py', encoding='utf-8').read()); print('Syntax OK')"
.\.venv\Scripts\python.exe -m streamlit run app.py --server.headless true --server.port 8501 --server.address 127.0.0.1
```

Open question: MongoDB was offline during verification; MongoDB upserts against a live server remain unverified. HDFS writes also remain unverified because no URI is configured.
