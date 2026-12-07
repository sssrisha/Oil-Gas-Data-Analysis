# Plan: Big Data Analytics in Oil & Gas
Owners: Srisha = data engineering, storage, dashboard. Nidhishree = analytics (Spark SQL, time series, anomaly detection).

## Decisions
- Processing engine: Spark (local mode, PySpark). Storage format: Parquet under data/processed.
- Storage backend switch in config: local (default) or hdfs (optional, when a Hadoop environment is available).
- MongoDB: dataset catalogue (source, file, rows, columns, dtypes, null counts, licence, citation) used by the front end. Cassandra: not used unless the team decides otherwise.
- Query translator: offline Spark SQL execution with illustrative MongoDB aggregation and Cassandra CQL equivalents; no live NoSQL execution.
- Front end (Streamlit + Plotly): dataset explorer, query runner showing each query and its output, dashboards, world map (GOGET fields, country production).

## Phases and status (update after each task)
1. [x] Setup: repo skeleton, venv (Python 3.12), JDK 17/21, Spark smoke test.
2. [x] Profile all sources (reports/data_profile.md, reports/open_questions.md).
3. [x] Clean to Parquet; flags and quarantine, no outlier removal (reports/cleaning_report.md).
4. [x] EIA curated series approved by Srisha.
5. [x] Storage: local/hdfs switch; MongoDB dataset catalogue.
6. [x] Hand-off tables for Nidhishree (cleaned Parquet with fixed column names; documented in docs/interfaces.md).
7. [x] Analytics results from Nidhishree written back as Parquet result tables.
8. [x] Dashboard: pages for datasets, queries, production, operations, anomalies, drilling, EIA/world map, and offline natural-language query translation.
9. [x] End-to-end run and tests; final report with data sources and licences.

## Definition of done for every task
Code runs from repo root; numbers printed come from real runs; report file written; open questions listed; nothing invented.
