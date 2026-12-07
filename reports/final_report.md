# Final Project Report

## Executive overview

The project delivers a polyglot local Big Data oil-and-gas analytics system:

- PySpark local-mode processing for cleaning and analytics.
- **18** configured Parquet catalogue tables measured at **117,497,282 bytes (112.05 MiB)** by the HDFS dry-run.
- Five verified analytics result tables under `Data/analytics/`.
- A local/HDFS storage switch with HDFS writes gated by a configured HDFS URI.
- A MongoDB dataset catalogue with an offline JSON fallback.
- An offline natural-language translator covering Spark SQL, MongoDB aggregation, and Cassandra CQL equivalents.
- A Streamlit/Plotly dashboard for datasets, queries, production, operations, anomalies, drilling, EIA/world map data, and NL translation.

No live HDFS or MongoDB write was claimed: local storage was active, `hdfs_uri` was unset, and MongoDB was offline during catalogue verification.

## Data engineering rules

The project distinguishes:

1. **Invalid values**: Volve negative oil/gas/water volumes or on-stream hours above 24.
2. **Missing values**: missing measurements remain NULL and are not imputed.
3. **Genuine extreme values**: retained and not deleted or converted into confirmed failures.

Unit isolation guardrails are:

- GOGET oil totals use `million bbl/y`.
- GOGET gas totals use `million m3/y`.
- BOE and values with other units are not added to those totals.
- Kaggle 1932-2014 oil/gas values are plotted separately and retain `UNVERIFIED` units. They are not added to verified-unit totals.
- Volve values assume source-sheet units only where documented, and assumed units are marked `UNVERIFIED` in analytics interfaces.
- Volve invalid daily records remain in the daily Parquet table and are copied to `Data/quarantine/volve_invalid.parquet`; they are excluded from valid production summaries.

## Data sources, licences, and citations

| Source | Raw input | Verified row facts | Licence | Citation |
|---|---|---:|---|---|
| Volve | `Data/raw/Volve_Production_data/Production_data/Volve production data.xlsx` | Daily 15,634; monthly 526; quarantine 24 | Equinor Open Data Licence | Equinor Volve Field Data (credit Equinor; no resale; provided as-is) |
| PET | `Data/raw/PET/` | 181,216 source series; 17,290,335 Spark read-back observations | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| NG | `Data/raw/NG/` | 16,094 source series; 1,071,931 Spark read-back observations | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| SEDS | `Data/raw/SEDS/` | 48,046 source series; 2,554,364 Spark read-back observations | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| INTL | `Data/raw/INTL/` | 104,434 source series; 5,171,358 Spark read-back observations | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| GOGET | `Data/raw/Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx` | Main 7,673; production 11,834; reserves 7,060 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; state that data was modified |
| Kaggle | `Data/raw/Oil and Gas 1932-2014.csv` | 15,521 rows; 41 columns; 1932-2014 | UNVERIFIED | Kaggle Oil and Gas 1932-2014; source page, author, and licence UNVERIFIED |

## Curated Parquet catalogue

All counts below come from `reports/dataset_catalogue.json`.

| Curated table | Source | Row count | Licence | Citation |
|---|---|---:|---|---|
| `Data/processed/eia/intl` | EIA | 5,171,358 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/eia/ng` | EIA | 1,071,931 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/eia/pet` | EIA | 17,290,335 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/eia/seds` | EIA | 2,554,364 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/eia_curated/crude_oil_production_intl.parquet` | EIA | 19,664 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/eia_curated/crude_oil_production_us.parquet` | EIA | 104,909 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/eia_curated/natural_gas_production.parquet` | EIA | 103,621 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/eia_curated/oil_gas_prices.parquet` | EIA | 193,633 | U.S. EIA Open Data | U.S. Energy Information Administration (EIA) |
| `Data/processed/goget/field_main.parquet` | GOGET | 7,673 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; modified data |
| `Data/processed/goget/field_production.parquet` | GOGET | 11,834 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; modified data |
| `Data/processed/goget/field_reserves.parquet` | GOGET | 7,060 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; modified data |
| `Data/processed/goget/gog_fields_map.parquet` | GOGET | 7,673 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; modified data |
| `Data/processed/goget/project_main.parquet` | GOGET | 359 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; modified data |
| `Data/processed/goget/project_production.parquet` | GOGET | 331 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; modified data |
| `Data/processed/goget/project_reserves.parquet` | GOGET | 431 | CC BY 4.0 | Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release; modified data |
| `Data/processed/kaggle/oil_gas_1932_2014.parquet` | Kaggle | 15,521 | UNVERIFIED | Kaggle Oil and Gas 1932-2014; source page, author, and licence UNVERIFIED |
| `Data/processed/volve/daily.parquet` | Volve | 15,634 | Equinor Open Data Licence | Equinor Volve Field Data (credit Equinor; no resale; data provided as-is) |
| `Data/processed/volve/monthly.parquet` | Volve | 526 | Equinor Open Data Licence | Equinor Volve Field Data (credit Equinor; no resale; data provided as-is) |

## Phase 7 analytics results

The analytics pipeline generated:

| Result table | Verified row count |
|---|---:|
| `Data/analytics/production_by_year.parquet` | 18 |
| `Data/analytics/well_production_summary.parquet` | 9 |
| `Data/analytics/anomaly_flags.parquet` | 3,872 |
| `Data/analytics/anomaly_summary.parquet` | 14 |
| `Data/analytics/country_production_summary.parquet` | 623 |

Schema validation passed for all five tables against `docs/interfaces.md`.

### Anomaly findings

The 3,872 anomaly flags include:

- Negative-volume flags: 4.
- On-stream-hours-over-24 flags: 20.
- Zero-pressure-while-on-stream flags: 1,924.
- Zero-temperature-while-on-stream flags: 1,924.

The largest zero-pressure/temperature finding is well 15/9-F-12 (code 5599), with 1,907 events for each type. The summary has 14 well/anomaly combinations. These are operational flags, not evidence of equipment failure or data corruption.

## Verification results

Exact commands and outcomes:

```text
.venv\Scripts\python.exe -m src.analytics.run_analytics
PASS - pipeline completed; five analytics tables generated.

.venv\Scripts\python.exe -m src.analytics.validate_outputs
PASS - all five schemas and data types match docs/interfaces.md.

.venv\Scripts\python.exe -m pytest tests/test_analytics.py
PASS - 4 passed, 1 warning.

.venv\Scripts\python.exe -m pytest
PASS - 21 passed, 1 warning.
```

Dashboard verification:

- Streamlit returned HTTP `200` on `http://127.0.0.1:8501`.
- `Data/analytics/anomaly_flags.parquet` exists.
- `Data/analytics/anomaly_summary.parquet` exists.
- The app's analytics branch is used; the not-both-present fallback warning is not used.

## Open questions

- MongoDB live upserts remain unverified because MongoDB was offline.
- HDFS writes remain unverified because `hdfs_uri` is unset.
- Kaggle source page, author, and licence remain UNVERIFIED.
- Volve production volumes and hours remain assumptions unless source units are independently confirmed.
