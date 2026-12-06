# Cleaning & Standardisation Report (Phase 3)

Executed via `.venv\Scripts\python -m src.clean.clean_all`. All raw files under `Data/raw/` remain untouched. WITSML Well B is excluded per `RESEARCH.md` and `config/config.yaml`.

## Spark Parquet Read-Back Verification
Every output Parquet table was read back with Spark (`spark.read.parquet(...).count()`):

| Table | Before Rows | After Rows | Spark Read-Back Count | Output Path |
|---|---:|---:|---:|---|
| Volve Daily | 15,634 | 15,634 | 15,634 | `Data/processed/volve/daily.parquet` |
| Volve Daily Quarantine | — | 24 | 24 | `Data/quarantine/volve_invalid.parquet` |
| Volve Monthly | 527 | 526 | 526 | `Data/processed/volve/monthly.parquet` |
| GOGET Field Main | 7,673 | 7,673 | 7,673 | `Data/processed/goget/field_main.parquet` |
| GOGET Field Production | 11,834 | 11,834 | 11,834 | `Data/processed/goget/field_production.parquet` |
| GOGET Field Reserves | 7,060 | 7,060 | 7,060 | `Data/processed/goget/field_reserves.parquet` |
| GOGET Map-Ready | 7,673 | 7,673 | 7,673 | `Data/processed/goget/gog_fields_map.parquet` |
| Kaggle Oil & Gas | 15,521 | 15,521 | 15,521 | `Data/processed/kaggle/oil_gas_1932_2014.parquet` |
| EIA `PET` | 181,216 series | 17,290,335 obs | 17,290,335 | `Data/processed/eia/pet` (partitioned by `frequency`) |
| EIA `NG` | 16,094 series | 1,071,931 obs | 1,071,931 | `Data/processed/eia/ng` (partitioned by `frequency`) |
| EIA `SEDS` | 48,046 series | 2,554,364 obs | 2,554,364 | `Data/processed/eia/seds` (partitioned by `frequency`) |
| EIA `INTL` | 104,434 series | 5,171,358 obs | 5,171,358 | `Data/processed/eia/intl` (partitioned by `frequency`) |

---

## 1. Volve (`Volve production data.xlsx`)
*Licence: Equinor Open Data Licence (credit Equinor; no resale).*

- **Daily (`Data/processed/volve/daily.parquet`):**
  - Parsed `DATEPRD` to date; renamed all 24 columns to lowercase `snake_case`; preserved `npd_well_bore_code` as string; kept all 15,634 rows (including injection rows and 24 invalid rows).
  - **Boolean flag counts:**
    - `is_producer` (`well_type == 'OP'`): **9,143**
    - `is_injector` (`well_type == 'WI'`): **6,491**
    - `flag_zero_pressure_onstream` (`avg_downhole_pressure == 0` and `on_stream_hrs > 0`): **1,924**
    - `flag_zero_temp_onstream` (`avg_downhole_temperature == 0` and `on_stream_hrs > 0`): **1,924**
    - `flag_negative_volume` (negative `bore_oil_vol`, `bore_gas_vol`, or `bore_wat_vol`): **4**
    - `flag_onstream_gt_24` (`on_stream_hrs > 24`): **20**
    - `is_invalid` (`flag_negative_volume` OR `flag_onstream_gt_24`): **24** (copied to `Data/quarantine/volve_invalid.parquet`)
- **Monthly (`Data/processed/volve/monthly.parquet`):**
  - Extracted row index 0 units row into `reports/units_volve.json` and dropped it from data rows (527 -> 526 rows).
  - Dropped empty column `GI`, cast numeric columns (`year`, `month` as `Int64`; `on_stream`, `oil`, `gas`, `water`, `wi` as `float64`), renamed to lowercase `snake_case`, and preserved `npd_code` as string.
  - Daily sheet units marked `"assumed same, UNVERIFIED"` in `reports/units_volve.json`.

---

## 2. GOGET (`Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx`)
*Licence: CC BY 4.0 (credit Global Energy Monitor, state that data was modified).*

- Converted `Field-level main data` (7,673 rows), `Field-level production data` (11,834 rows), and `Field-level reserves data` (7,060 rows) to Parquet with lowercase `snake_case` columns and string `unit_id`.
- Built `Data/processed/goget/gog_fields_map.parquet` (7,673 rows, 1 row per `unit_id`):
  - `has_valid_coords == true`: **7,055** rows
  - Joined most recent non-future (`data_year <= 2026`) converted production without mixing units:
    - `oil_million_bbl_per_y` (from `million bbl/y`): **5,142** fields populated
    - `gas_million_m3_per_y` (from `million m³/y` / `million m3/y`): **4,573** fields populated

---

## 3. Kaggle CSV (`Oil and Gas 1932-2014.csv`)
*Licence & Units: **UNVERIFIED** (recorded in Parquet schema metadata: `units_status = UNVERIFIED`, `source_licence = UNVERIFIED`).*

- Standardised all 41 column names to lowercase `snake_case`, preserved `id` and `iso3numeric` as strings, and kept all 15,521 rows and all nulls untouched.

---

## 4. EIA (`PET`, `NG`, `SEDS`, `INTL`)
*Licence: U.S. Energy Information Administration (cite EIA).*

- Filtered out non-series metadata lines (lines without `series_id` or `data`), exploded `data` arrays, parsed `period_raw` (`YYYY`, `YYYYMM`, `YYYYMMDD`, `YYYYQ1`–`YYYYQ4`) to `period_date`, cast `value` with `try_cast(... as double)` (mapping non-numeric markers such as `'NA'` to `NULL`), and wrote Parquet partitioned by `frequency`.
- Generated **`Data/processed/eia_curated_candidates.csv`** (**4,611** candidate series) for review using these explicit rules (`frequency` in `A`, `M`):
  - **PET `(a) crude_oil_prod_pet`** (**506** series): `lower(name)` contains `'crude oil'` and `'production'`, `lower(units)` in `('thousand barrels per day', 'thousand barrels')`.
  - **INTL `(a) crude_oil_prod_intl`** (**1,044** series): `lower(name)` contains `'crude oil'` and `'production'`, `lower(units) == 'thousand barrels per day'`.
  - **NG `(b) natural_gas_prod_ng`** (**445** series): `lower(name)` contains `'natural gas'` and (`'marketed production'` or `'dry production'` or `'gross withdrawals'`), `lower(units)` in `('million cubic feet', 'billion cubic feet')`.
  - **INTL `(b) natural_gas_prod_intl`** (**528** series): `lower(name)` contains `'dry natural gas production'`, `lower(units)` in `('billion cubic feet', 'billion cubic meters')`.
  - **PET `(c) crude_oil_price_pet`** (**80** series): `lower(name)` contains `'crude oil'` and `'price'`, `lower(units) == 'dollars per barrel'`.
  - **NG `(c) natural_gas_price_ng`** (**2,008** series): `lower(name)` contains `'natural gas'` and `'price'`, `lower(units)` in `('dollars per thousand cubic feet', 'dollars per million btu')`.
