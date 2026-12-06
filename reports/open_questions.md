# Open Questions & Data Anomalies (Unresolved)

## Volve (`Volve production data.xlsx`)
1. **Negative volumes (4 rows):** `BORE_WAT_VOL` / `BORE_OIL_VOL` / `BORE_GAS_VOL` has 4 negative values. Are these metering/allocation corrections or invalid records for quarantine?
2. **`ON_STREAM_HRS > 24` (20 rows):** Physically impossible for a 24-hour day; confirm quarantine rule.
3. **Zero downhole pressure/temperature while on stream (1,924 rows):** `AVG_DOWNHOLE_PRESSURE == 0` or `AVG_DOWNHOLE_TEMPERATURE == 0` when `ON_STREAM_HRS > 0`. Are these gauge dropouts/uncalibrated zeros rather than shut-ins?
4. **`WELL_TYPE` vs `FLOW_KIND` disagreement (18 rows):** `15/9-F-1 C` (2 rows) and `15/9-F-5` (16 rows) have `WELL_TYPE == 'WI'` with `FLOW_KIND == 'production'`. Should `is_producer` / `is_injector` follow `WELL_TYPE`, `FLOW_KIND`, or flag the disagreement?
5. **Daily sheet units:** Units are explicitly given in row 0 of the Monthly sheet (`hrs`, `Sm3`), but not in the Daily sheet. Are Daily sheet volumes confirmed `Sm3`?

## EIA (`PET`, `NG`, `SEDS`, `INTL`)
6. **Non-series JSON lines:** Each EIA file has more total JSON lines than `series_id`-bearing lines (`PET`: 195,293 vs 181,216; `NG`: 18,192 vs 16,094; `SEDS`: 49,640 vs 48,046; `INTL`: 105,082 vs 104,434). These extra lines appear to be category metadata nodes; confirm they should be excluded when exploding series observations.
7. **Unit string inconsistencies:** Minor spelling/spacing variants exist (e.g., `PET` has `"Thouand Barrels per Day"`, `"Thousand Barrels  per Day"`, and `"Thousand Barrels per Day"`; `SEDS` has `"Million metric tons CO2"` and `"Million metric tons CO2  "`). Should these be preserved as-is or normalized in a separate display column?
8. **Mixed frequencies and period formats:** `PET`/`NG` include `4` (4-weekly?), `W`, `D`, `M`, `A`; `INTL` includes `Q` (e.g. `2026Q2`). How should quarterly (`YYYYQN`) periods be parsed to a date?
9. **Curated series selection:** `INTL` `"production"` series span 8 different units; curated series for oil/gas production and prices require explicit approval.

## GOGET (`Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx`)
10. **Future `Data Year` values in production:** `Field-level production data` contains rows with `Data Year` 2026 (1 row), 2027 (3 rows), 2028 (1 row), and 2029 (1 row), plus 20 null `Data Year` rows. Are 2026–2029 projected values or invalid?
11. **Missing coordinates (618 rows):** `Field-level main data` has 618 rows with null `Latitude`/`Longitude` (7,055 valid coordinate rows out of 7,673).
12. **Mixed production units:** `Units (converted)` has `million bbl/y` (6,749), `million m³/y` (5,025), and `million boe/y` (60). Should `million boe/y` be kept in a separate column or excluded from `oil_million_bbl_per_y` / `gas_million_m3_per_y`?
13. **Inconsistent reserves classifications:** `Field-level reserves data` has many inconsistent `Reserves classification` strings (e.g., `"2p reserves"` vs `"2P reserves"`).

## Kaggle (`Oil and Gas 1932-2014.csv`)
14. **Unverified units and licence:** Source page, author, licence, and exact units for `oil_prod32_14` and `gas_prod55_14` are not yet verified from the original dataset documentation.
15. **Missing country codes:** 415 rows have null `id` (ISO3) and 1,267 rows have null `eiacty`.

## Added During Phase 3 Cleaning
16. **EIA non-numeric observation values (`'NA'`, etc.):** Spark ANSI mode rejected non-numeric string values (such as `'NA'`) in EIA `data` arrays; `try_cast(... as double)` was used to map them to `NULL`. Confirm whether an explicit raw-value flag is desired or `NULL` is sufficient.
17. **GOGET `gog_fields_map` exclusions:** Future `data_year > 2026` rows (6 rows across 2027–2029) and `million boe/y` rows (60 rows) were excluded from `oil_million_bbl_per_y` and `gas_million_m3_per_y` (all raw rows remain in `field_production.parquet`). Confirm this matches dashboard expectations.
18. **EIA curated candidates approval:** `Data/processed/eia_curated_candidates.csv` contains 4,611 candidate series across PET, NG, and INTL. Review and approve which subsets/rules should be materialized into curated EIA tables in Phase 4.
