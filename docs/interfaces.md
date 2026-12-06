# Analytics Output Interfaces
**Status: DRAFT - for review by Nidhishree**

This document defines the 5 Parquet tables that the Analytics module (`Nidhishree`) will write into `Data/analytics/`. All column names use lowercase `snake_case`, original IDs are preserved as strings, and quantities with different units are never summed.

---

## 1. `Data/analytics/production_by_year.parquet`
- **Source tables:** `Data/processed/volve/daily.parquet`, `Data/processed/eia_curated/crude_oil_production_intl.parquet`, `Data/processed/eia_curated/crude_oil_production_us.parquet`, `Data/processed/eia_curated/natural_gas_production.parquet`, `Data/processed/kaggle/oil_gas_1932_2014.parquet`
- **Key columns:** `source`, `year`, `commodity`, `units`
- **Schema:**
  - `source` (`string`, unit: `—`) — e.g. `volve`, `eia_intl`, `eia_pet`, `eia_ng`, `kaggle`
  - `year` (`int`, unit: `calendar year`)
  - `commodity` (`string`, unit: `—`) — `oil` or `gas`
  - `total_volume` (`double`, unit: `see units column`)
  - `units` (`string`, unit: `—`) — e.g. `Sm3`, `thousand barrels per day`, `billion cubic feet`, `UNVERIFIED`
  - `record_count` (`bigint`, unit: `rows`)

## 2. `Data/analytics/well_production_summary.parquet`
- **Source tables:** `Data/processed/volve/daily.parquet` (excluding `is_invalid == true` or flagged separately)
- **Key columns:** `npd_well_bore_code`, `npd_well_bore_name`
- **Schema:**
  - `npd_well_bore_code` (`string`, unit: `—`)
  - `npd_well_bore_name` (`string`, unit: `—`)
  - `well_type` (`string`, unit: `—`)
  - `first_date` (`date`, unit: `YYYY-MM-DD`)
  - `last_date` (`date`, unit: `YYYY-MM-DD`)
  - `active_days` (`bigint`, unit: `days`)
  - `total_on_stream_hrs` (`double`, unit: `hrs (assumed, UNVERIFIED)`)
  - `total_oil_vol` (`double`, unit: `Sm3 (assumed, UNVERIFIED)`)
  - `total_gas_vol` (`double`, unit: `Sm3 (assumed, UNVERIFIED)`)
  - `total_wat_vol` (`double`, unit: `Sm3 (assumed, UNVERIFIED)`)
  - `total_wi_vol` (`double`, unit: `Sm3 (assumed, UNVERIFIED)`)

## 3. `Data/analytics/country_production_summary.parquet`
- **Source tables:** `Data/processed/eia_curated/crude_oil_production_intl.parquet`, `Data/processed/eia_curated/natural_gas_production.parquet`, `Data/processed/goget/gog_fields_map.parquet`, `Data/processed/kaggle/oil_gas_1932_2014.parquet`
- **Key columns:** `country_name`, `geography`, `source`, `commodity`, `units`
- **Schema:**
  - `country_name` (`string`, unit: `—`)
  - `geography` (`string`, unit: `ISO3 / EIA code`)
  - `source` (`string`, unit: `—`)
  - `commodity` (`string`, unit: `—`)
  - `latest_year` (`int`, unit: `calendar year`)
  - `latest_value` (`double`, unit: `see units column`)
  - `units` (`string`, unit: `—`)

## 4. `Data/analytics/anomaly_flags.parquet`
- **Source tables:** `Data/processed/volve/daily.parquet`
- **Key columns:** `npd_well_bore_code`, `dateprd`
- **Schema:**
  - `npd_well_bore_code` (`string`, unit: `—`)
  - `npd_well_bore_name` (`string`, unit: `—`)
  - `dateprd` (`date`, unit: `YYYY-MM-DD`)
  - `anomaly_type` (`string`, unit: `—`) — e.g. `zero_pressure_onstream`, `zero_temp_onstream`, `statistical_outlier`, `invalid_record`
  - `severity` (`string`, unit: `—`)
  - `metric_name` (`string`, unit: `—`)
  - `metric_value` (`double`, unit: `see source column unit`)
  - `is_invalid` (`boolean`, unit: `flag`)

## 5. `Data/analytics/anomaly_summary.parquet`
- **Source tables:** `Data/analytics/anomaly_flags.parquet`
- **Key columns:** `npd_well_bore_code`, `anomaly_type`
- **Schema:**
  - `npd_well_bore_code` (`string`, unit: `—`)
  - `npd_well_bore_name` (`string`, unit: `—`)
  - `anomaly_type` (`string`, unit: `—`)
  - `event_count` (`bigint`, unit: `rows`)
  - `first_date` (`date`, unit: `YYYY-MM-DD`)
  - `last_date` (`date`, unit: `YYYY-MM-DD`)
