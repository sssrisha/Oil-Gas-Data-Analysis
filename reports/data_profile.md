# Data Profile Report

Generated from `python -m src.profile.profile_all`. Detailed per-source JSON profiles (including column-level null counts, dtypes, and up to 20 example rows per check) are stored in `reports/profile/`.

## Summary Table
| Source | Dataset / Sheet | Rows | Columns | Key Coverage |
|---|---|---:|---:|---|
| Volve (`Volve production data.xlsx`) | Daily Production Data | 15,634 | 24 | 7 wells, 2007-09-01 to 2016-12-01 |
| Volve (`Volve production data.xlsx`) | Monthly Production Data | 527 | 10 | Includes 1 units row at index 0 |
| EIA `PET` (`PET.txt`) | Bulk JSON-lines | 181,216 series | — | 17,290,335 observations (`1859` to `20261103`) |
| EIA `NG` (`NG.txt`) | Bulk JSON-lines | 16,094 series | — | 1,071,931 observations (`1900` to `20261103`) |
| EIA `SEDS` (`SEDS.txt`) | Bulk JSON-lines | 48,046 series | — | 2,554,364 observations (`1960` to `2024`) |
| EIA `INTL` (`INTL.txt`) | Bulk JSON-lines | 104,434 series | — | 5,171,358 observations (`1949` to `2026Q2`) |
| GOGET (`Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx`) | Field-level main data | 7,673 | 27 | 7,673 Unit IDs, 95 countries |
| GOGET (`Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx`) | Field-level production data | 11,834 | 9 | 6,045 Unit IDs (all 6,045 exist in main) |
| GOGET (`Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx`) | Field-level reserves data | 7,060 | 10 | 4,251 Unit IDs |
| Kaggle (`Oil and Gas 1932-2014.csv`) | Country-year CSV | 15,521 | 41 | 187 `cty_name` / 181 `id`, years 1932–2014 |

---

## A. Volve Production Data (`Volve production data.xlsx`)
*Licence: Equinor Open Data Licence (credit Equinor; no resale).*

### Daily Production Data
- **Shape:** 15,634 rows × 24 columns
- **Duplicates:** 0 full-row duplicates; 0 duplicate `(NPD_WELL_BORE_NAME, DATEPRD)` keys
- **Date range:** `2007-09-01` to `2016-12-01`
- **Distinct wells (`NPD_WELL_BORE_NAME`):** 7

#### Per Well / `WELL_TYPE` / `FLOW_KIND`
| Well | `WELL_TYPE` | `FLOW_KIND` | Rows | First Date | Last Date | Null `BORE_OIL_VOL` | Null `AVG_DOWNHOLE_PRESSURE` |
|---|---|---|---:|---|---|---:|---:|
| `15/9-F-1 C` | `OP` | `production` | 744 | 2014-04-08 | 2016-04-21 | 0 | 3 |
| `15/9-F-1 C` | `WI` | `production` | 2 | 2014-04-07 | 2014-07-07 | 0 | 0 |
| `15/9-F-11` | `OP` | `production` | 1,165 | 2013-07-08 | 2016-09-17 | 0 | 6 |
| `15/9-F-12` | `OP` | `production` | 3,056 | 2008-02-12 | 2016-09-17 | 0 | 6 |
| `15/9-F-14` | `OP` | `production` | 3,056 | 2008-02-12 | 2016-09-17 | 0 | 6 |
| `15/9-F-15 D` | `OP` | `production` | 978 | 2014-01-12 | 2016-09-17 | 0 | 0 |
| `15/9-F-4` | `WI` | `injection` | 3,327 | 2007-09-01 | 2016-12-01 | 3,327 | 3,327 |
| `15/9-F-5` | `OP` | `production` | 144 | 2016-04-12 | 2016-09-17 | 0 | 144 |
| `15/9-F-5` | `WI` | `injection` | 3,146 | 2007-09-01 | 2016-09-18 | 3,146 | 3,146 |
| `15/9-F-5` | `WI` | `production` | 16 | 2016-04-11 | 2016-09-12 | 0 | 16 |

#### Quality Checks (Invalid vs. Missing vs. Operational/Extreme)
- **Invalid values (physically impossible):**
  - Negative `BORE_WAT_VOL`, `BORE_OIL_VOL`, or `BORE_GAS_VOL`: **4** rows
  - `ON_STREAM_HRS > 24`: **20** rows
- **Missing values:**
  - `BORE_OIL_VOL`, `BORE_GAS_VOL`, `BORE_WAT_VOL` are null on **6,473** rows (exact match to the 3,327 `15/9-F-4` + 3,146 `15/9-F-5` injection rows).
  - `AVG_DOWNHOLE_PRESSURE` and `AVG_DOWNHOLE_TEMPERATURE` are null on **6,654** rows.
- **Zero / operational anomalies (kept, not invalid):**
  - `AVG_DOWNHOLE_PRESSURE == 0` or `AVG_DOWNHOLE_TEMPERATURE == 0` with `ON_STREAM_HRS > 0`: **1,924** rows
  - `AVG_DOWNHOLE_PRESSURE == 0` or `AVG_DOWNHOLE_TEMPERATURE == 0` with `ON_STREAM_HRS == 0`: **388** rows
  - `WELL_TYPE` and `FLOW_KIND` disagree (`WI` with `production` or `OP` with `injection`): **18** rows (2 on `15/9-F-1 C`, 16 on `15/9-F-5`)

### Monthly Production Data
- **Shape:** 527 rows × 10 columns (0 full-row duplicates)
- **Units row (index 0):** `On Stream = "hrs"`, `Oil = "Sm3"`, `Gas = "Sm3"`, `Water = "Sm3"`, `GI = "Sm3"`, `WI = "Sm3"` (metadata columns null).
- **Empty column:** `GI` has **526** nulls out of 527 rows (only the units row is non-null).
- **`NPDCode` match:** The 7 distinct `NPDCode` values (`[5351, 5599, 5693, 5769, 7078, 7289, 7405]`) exactly match `NPD_WELL_BORE_CODE` in the daily sheet (`monthly_codes_subset_of_daily = true`).

---

## B. EIA Bulk Datasets (`PET`, `NG`, `SEDS`, `INTL`)
*Licence: U.S. Energy Information Administration (cite EIA).*

| Source | Total JSON Lines | Series Count (`series_id` non-null) | Total Observations | Min `start` | Max `end` | Distinct Units | Frequencies (`f`: count) |
|---|---:|---:|---:|---|---|---:|---|
| `PET` | 195,293 | 181,216 | 17,290,335 | `1859` | `20261103` | 29 | `A`: 94,773; `M`: 84,817; `W`: 1,159; `4`: 436; `D`: 31 |
| `NG` | 18,192 | 16,094 | 1,071,931 | `1900` | `20261103` | 20 | `A`: 12,911; `M`: 3,165; `W`: 13; `D`: 5 |
| `SEDS` | 49,640 | 48,046 | 2,554,364 | `1960` | `2024` | 31 | `A`: 48,046 |
| `INTL` | 105,082 | 104,434 | 5,171,358 | `1949` | `2026Q2` | 17 | `A`: 100,459; `M`: 2,186; `Q`: 1,789 |

- **INTL series containing `"production"` (case-insensitive) by units:**
  - `thousand barrels per day`: 7,779
  - `quadrillion Btu`: 5,288
  - `terajoules`: 3,412
  - `million metric tons of oil equivalent`: 3,412
  - `1000 metric tons`: 3,059
  - `thousand short tons`: 1,855
  - `billion cubic feet`: 1,056
  - `billion cubic meters`: 1,056
- **INTL `<a>` and `<b>` codes:** Full counts and 3 example series names per code are recorded in `reports/profile/eia_intl.json` (e.g., `code_b = "1"` has 27,700 production-type series, `code_b = "2"` has 30,013 consumption-type series, `code_b = "3"`/`"4"` are imports/exports).

---

## C. GOGET (`Global-Oil-and-Gas-Extraction-Tracker-March-2026.xlsx`)
*Licence: CC BY 4.0 (credit Global Energy Monitor, state that data was modified).*

- **Field-level main data:** 7,673 rows × 27 columns; **7,673** distinct `Unit ID`s; **95** distinct `Country/Area`s; **7,055** rows with valid `Latitude` (`-90..90`) and `Longitude` (`-180..180`).
  - `Fuel type`: `oil and gas` (4,945), `oil` (1,376), `gas` (1,296), `gas and condensate` (56)
  - `Status`: `operating` (6,481), `discovered` (455), `mothballed` (240), `in-development` (229), `<NULL>` (213), `abandoned` (21), `decommissioning` (17), `cancelled` (10), `underground gas storage` (6), `exploration` (1)
  - `Location accuracy`: `exact` (6,035), `approximate` (1,021), `<NULL>` (617)
  - `Onshore/Offshore`: `onshore` (5,181), `offshore` (2,049), `unknown` (443)
- **Field-level production data:** 11,834 rows × 9 columns; **6,045** distinct `Unit ID`s (all **6,045** exist in `Field-level main data`; 0 missing).
  - `Units (converted)`: `million bbl/y` (6,749), `million m³/y` (5,025), `million boe/y` (60)
  - `Data Year`: mostly 2022–2025 (`2024`: 4,654; `2023`: 2,860; `2022`: 1,609; `2025`: 737), with historical years back to 1975, 20 nulls, and 6 rows in 2026–2029.
- **Field-level reserves data:** 7,060 rows × 10 columns; **4,251** distinct `Unit ID`s. Reserves classification labels vary widely (full counts in `reports/profile/goget.json`) and must not be summed.

---

## D. Kaggle CSV (`Oil and Gas 1932-2014.csv`)
*Licence: UNVERIFIED.*

- **File size:** 3,790,276 bytes
- **Shape:** 15,521 rows × 41 columns
- **Geography:** 187 distinct `cty_name`, 181 distinct `id` (415 rows have null `id`; 1,267 rows have null `eiacty`)
- **Year range:** `1932` to `2014`
- **Non-null production counts:** `oil_prod32_14` = **10,103**; `gas_prod55_14` = **8,812**
- **Top 5 countries by `oil_prod32_14` in 2014:**
  1. Russian Federation (`RUS`): `503,332,965.966`
  2. Saudi Arabia (`SAU`): `484,820,055.006`
  3. United States (`USA`): `430,910,122.26`
  4. China (`CHN`): `208,614,792.09`
  5. Canada (`CAN`): `179,423,942.418`
