# EIA Curation Report (Phase 4)

Executed via `.venv\Scripts\python -m src.clean.build_eia_curated` using `Data/processed/eia_curated_candidates.csv` and the partitioned EIA Parquet tables under `Data/processed/eia/`.
*Licence: U.S. Energy Information Administration (cite EIA).*

## Curated Tables & Spark Read-Back Counts
| Curated Table | Source(s) | Frequencies | Series Count | Verified Row Count | Output Path |
|---|---|---|---:|---:|---|
| `crude_oil_production_intl.parquet` | `INTL` | `A` | 522 | 19,664 | `Data/processed/eia_curated/crude_oil_production_intl.parquet` |
| `crude_oil_production_us.parquet` | `PET` | `A`, `M` | 506 | 104,909 | `Data/processed/eia_curated/crude_oil_production_us.parquet` |
| `natural_gas_production.parquet` | `NG`, `INTL` | `A`, `M` | 973 | 103,621 | `Data/processed/eia_curated/natural_gas_production.parquet` |
| `oil_gas_prices.parquet` | `PET`, `NG` | `A`, `M` | 2,086 | 193,633 | `Data/processed/eia_curated/oil_gas_prices.parquet` |

## Selection Rules Applied
1. **`crude_oil_production_intl.parquet`:** `INTL` series where `lower(name)` contains `'crude oil'` and `'production'`, `lower(units) == 'thousand barrels per day'`, `frequency == 'A'`. Preserves `geography` (ISO3/region code), `series_id`, `name`, `units`, `period_raw`, `period_date`, `value`.
2. **`crude_oil_production_us.parquet`:** `PET` series where `lower(name)` contains `'crude oil'` and `'production'`, `lower(units)` in `('thousand barrels per day', 'thousand barrels')`, `frequency` in `('A', 'M')`.
3. **`natural_gas_production.parquet`:**
   - `NG` series where `lower(name)` contains `'natural gas'` and (`'marketed production'` or `'dry production'` or `'gross withdrawals'`), `lower(units)` in `('million cubic feet', 'billion cubic feet')`, `frequency` in `('A', 'M')`.
   - `INTL` series where `lower(name)` contains `'dry natural gas production'`, `lower(units)` in `('billion cubic feet', 'billion cubic meters')`, `frequency` in `('A', 'M')`.
4. **`oil_gas_prices.parquet`:**
   - `PET` series where `lower(name)` contains `'crude oil'` and `'price'`, `lower(units) == 'dollars per barrel'`, `frequency` in `('A', 'M')`.
   - `NG` series where `lower(name)` contains `'natural gas'` and `'price'`, `lower(units)` in `('dollars per thousand cubic feet', 'dollars per million btu')`, `frequency` in `('A', 'M')`.
