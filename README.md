# Oil & Gas Big Data Analysis

This project is a local, polyglot Big Data analytics application for oil-and-gas data. The implementation uses PySpark for large-data cleaning and analytics, Parquet for curated datasets and result tables, a local/HDFS storage switch, a MongoDB dataset catalogue with JSON fallback, and an offline natural-language translator for Spark SQL, MongoDB aggregation, and Cassandra CQL examples.

## Quick start

Run commands from the repository root on Windows.

```powershell
# Create or activate the project environment
.\.venv\Scripts\Activate.ps1

# Run analytics
.\.venv\Scripts\python.exe -m src.analytics.run_analytics
.\.venv\Scripts\python.exe -m src.analytics.validate_outputs

# Run tests
.\.venv\Scripts\python.exe -m pytest tests/test_analytics.py
.\.venv\Scripts\python.exe -m pytest

# Launch the dashboard
.\.venv\Scripts\python.exe -m streamlit run app.py --server.headless true --server.port 8501 --server.address 127.0.0.1
```

Open `http://127.0.0.1:8501`.

## Architecture

- `Data/raw/`: read-only source files.
- `Data/processed/`: cleaned and curated Parquet datasets.
- `Data/quarantine/`: physically invalid Volve records.
- `Data/analytics/`: five analytics result tables.
- `src/clean/`: source-specific cleaning modules.
- `src/storage/`: HDFS sync and MongoDB catalogue support.
- `src/analytics/`: production, well, anomaly, and natural-language analytics.
- `app.py`: Streamlit/Plotly dashboard.
- `docs/interfaces.md`: analytics output contracts.
- `reports/dataset_catalogue.json`: MongoDB-offline catalogue fallback.

The storage backend is selected by `config/config.yaml`. The default is local storage; HDFS writes require a configured `hdfs_uri`. MongoDB catalogue writes use the configured URI and fall back to the JSON catalogue when MongoDB is unavailable. The NL translator is offline and produces illustrative SQL/aggregation/CQL only; it does not execute live NoSQL queries.

## Data guardrails

- Oil and gas units are never mixed or summed. The GOGET oil unit is `million bbl/y`; the GOGET gas unit is `million m3/y`.
- Kaggle Oil and Gas 1932-2014 values remain separate and are tagged `UNVERIFIED` for units.
- Volve negative oil/gas/water volumes and on-stream hours above 24 remain visible, are invalid when both relevant flags apply, and are copied to `Data/quarantine/volve_invalid.parquet`.
- Missing values are retained. Extreme values are retained and are not treated as automatically proven failures.

## Key reports

- `reports/final_report.md`: final verification and source/licence report.
- `reports/dataset_catalogue.json`: 18-table catalogue metadata.
- `reports/storage_report.md`: HDFS, MongoDB, and dashboard verification.
- `reports/cleaning_report.md`: cleaning rules and Spark read-back counts.
- `reports/eia_curation_report.md`: approved EIA curated series.

