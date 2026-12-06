RULES
1. Never invent data, row counts, column names, file sizes, units or results. Every number you report must come from code you ran in this repo. If you cannot verify something, write "UNVERIFIED".
2. Never fill, impute, interpolate or delete data unless a task explicitly tells you to. Do NOT remove outliers. Extreme values are kept; they may be genuine operational anomalies. Invalid records (physically impossible values) go to a separate quarantine table, never silently dropped.
3. Distinguish three things in every report: invalid values, missing values, genuine extreme values.
4. Raw files in data/raw are read-only. Never modify or delete them. Never commit data/ to git.
5. All paths, storage backend and parameters come from config/config.yaml. No hardcoded absolute paths in code.
6. Processing uses PySpark (local mode) wherever a dataset is large or nested; pandas is allowed only for small files (under 50 MB) and for Excel reading.
7. Keep code modular: one module per source under src/, shared helpers under src/common/. Every script runs from the repo root with `python -m src.<module>`.
8. If a command fails, show the exact error text and STOP. Do not work around errors by changing the task, installing system software, or guessing. Report and wait.
9. Do not add technologies that are not requested.
10. End every task with a report: what you did, files created, exact commands to re-run, verified numbers, and any open question.
11. At the start of every task read RESEARCH.md and PLAN.md; update PLAN.md status when a task finishes.

Known sources (folder under Data/raw): Volve_Production_data, PET, NG, SEDS, INTL (EIA bulk JSON-lines, one series per line), GOGET (Global Energy Monitor tracker xlsx: Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx), Kaggle_OilGas_1932_2014 (country-year CSV: Oil and Gas 1932-2014.csv). Note: NA-NA-EnergisticsWell2016-B (WITSML Well B) is excluded from this project.
Licences to preserve in all outputs: Volve = Equinor Open Data Licence (credit Equinor, no resale); GOGET = CC BY 4.0 (credit Global Energy Monitor, state that data was modified); EIA = cite U.S. Energy Information Administration.
