# Data Dictionary (Programmatically Generated)

Generated from Parquet files under `Data/processed/` via `python -m src.common.build_dictionary`.

## Flag Column Definitions
- `is_producer`: True when well_type == 'OP' (oil producer).
- `is_injector`: True when well_type == 'WI' (water injector).
- `flag_zero_pressure_onstream`: True when avg_downhole_pressure == 0 and on_stream_hrs > 0.
- `flag_zero_temp_onstream`: True when avg_downhole_temperature == 0 and on_stream_hrs > 0.
- `flag_negative_volume`: True when any of bore_oil_vol, bore_gas_vol, or bore_wat_vol < 0.
- `flag_onstream_gt_24`: True when on_stream_hrs > 24 (physically impossible for a 24h day).
- `is_invalid`: True when flag_negative_volume OR flag_onstream_gt_24 (copied to quarantine).
- `has_valid_coords`: True when latitude is in [-90, 90] and longitude is in [-180, 180] (both non-null).

## `Data/processed/eia/intl`
- **Rows:** 5,171,358 | **Columns:** 8

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `series_id` | `string` | — | 0 | 0.0% | — | — | `INTL.26-2-HND-MTOE.A`, `INTL.26-2-HND-QBTU.A`, `INTL.26-2-HND-TJ.A` |
| `name` | `string` | — | 0 | 0.0% | — | — | `Dry natural gas consumption, Honduras, Annual`, `Dry natural gas consumption, Croatia, Annual`, `Dry natural gas consumption, Kiribati, Annual` |
| `units` | `string` | — | 0 | 0.0% | — | — | `million metric tons of oil equivalent`, `quadrillion Btu`, `terajoules` |
| `geography` | `string` | — | 0 | 0.0% | — | — | `HND`, `HRV`, `KIR` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `2024`, `2023`, `2022` |
| `period_date` | `date` | — | 0 | 0.0% | 1949-01-01 | 2026-07-01 | `2024-01-01`, `2023-01-01`, `2022-01-01` |
| `value` | `double` | see units column per series | 460,201 | 8.9% | -323450.0114944722 | 6.394028977801784E8 | `0.0`, `82.44250806`, `90.34593792` |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `A` |

## `Data/processed/eia/ng`
- **Rows:** 1,071,931 | **Columns:** 7

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `series_id` | `string` | — | 0 | 0.0% | — | — | `NG.RNGWHHD.M`, `NG.NGM_EPG0_ENG_YFLF-Z00_MMCF.M`, `NG.NGM_EPG0_ENG_YSPL-NPL_MMCF.M` |
| `name` | `string` | — | 0 | 0.0% | — | — | `Henry Hub Natural Gas Spot Price, Monthly`, `Fort Lauderdale, FL Liquefied Natural Gas Exports, Monthly`, `Sabine Pass, LA Liquefied Natural Gas Exports to Poland, Monthly` |
| `units` | `string` | — | 0 | 0.0% | — | — | `Dollars per Million Btu`, `Million Cubic Feet` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `202610`, `202609`, `202608` |
| `period_date` | `date` | — | 0 | 0.0% | 1900-01-01 | 2026-11-03 | `2026-10-01`, `2026-09-01`, `2026-08-01` |
| `value` | `double` | see units column per series | 50,832 | 4.74% | -6498093.0 | 1.38750746E8 | `2.99`, `2.95`, `2.78` |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `M` |

## `Data/processed/eia/pet`
- **Rows:** 17,290,335 | **Columns:** 7

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `series_id` | `string` | — | 0 | 0.0% | — | — | `PET.MG1RP_R40_1.M`, `PET.M_EPOOR_YIY_NUS_MBBL.M`, `PET.MG1RP_R50_1.M` |
| `name` | `string` | — | 0 | 0.0% | — | — | `Rocky Mountain (PADD 4) Refinery and Blender Net Production of Reformulated Moto`, `U.S. Refinery Net Input of Biofuels (incl. Fuel Ethanol), Monthly`, `Rocky Mountain (PADD 4) Refinery and Blender Net Production of Reformulated Moto` |
| `units` | `string` | — | 0 | 0.0% | — | — | `Thousand Barrels` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `202608`, `201910`, `202607` |
| `period_date` | `date` | — | 0 | 0.0% | 1859-01-01 | 2026-11-03 | `2026-08-01`, `2019-10-01`, `2026-07-01` |
| `value` | `double` | see units column per series | 3,391,192 | 19.61% | -2568339.0 | 6.4323294E7 | `1669.0`, `2109.0`, `1537.0` |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `M` |

## `Data/processed/eia/seds`
- **Rows:** 2,554,364 | **Columns:** 7

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `series_id` | `string` | — | 0 | 0.0% | — | — | `SEDS.TEICD.AK.A`, `SEDS.TEICD.AL.A`, `SEDS.TEICD.AR.A` |
| `name` | `string` | — | 0 | 0.0% | — | — | `Total energy average price in the industrial sector, Alaska`, `Total energy average price in the industrial sector, Alabama`, `Total energy average price in the industrial sector, Arkansas` |
| `units` | `string` | — | 0 | 0.0% | — | — | `Dollars per million Btu`, `Percent`, `Billion Btu` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `2024`, `2023`, `2022` |
| `period_date` | `date` | — | 0 | 0.0% | 1960-01-01 | 2024-01-01 | `2024-01-01`, `2023-01-01`, `2022-01-01` |
| `value` | `double` | see units column per series | 0 | 0.0% | -1.3751351E7 | 1.03447522E8 | `13.42`, `14.74`, `15.95` |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `A` |

## `Data/processed/eia_curated/crude_oil_production_intl.parquet`
- **Rows:** 19,664 | **Columns:** 8

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `series_id` | `string` | — | 0 | 0.0% | — | — | `INTL.57-1-AGO-TBPD.A`, `INTL.57-1-ABW-TBPD.A`, `INTL.57-1-AFG-TBPD.A` |
| `name` | `string` | — | 0 | 0.0% | — | — | `Crude oil including lease condensate production, Angola, Annual`, `Crude oil including lease condensate production, Aruba, Annual`, `Crude oil including lease condensate production, Afghanistan, Annual` |
| `units` | `string` | — | 0 | 0.0% | — | — | `thousand barrels per day` |
| `geography` | `string` | — | 0 | 0.0% | — | — | `AGO`, `ABW`, `AFG` |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `A` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `2025`, `2024`, `2023` |
| `period_date` | `date` | — | 0 | 0.0% | 1973-01-01 | 2025-01-01 | `2025-01-01`, `2024-01-01`, `2023-01-01` |
| `value` | `double` | see units column per series | 1,321 | 6.72% | 0.0 | 104007.84740914834 | `1030.8147238615236`, `1135.7951564147422`, `1144.402146816957` |

## `Data/processed/eia_curated/crude_oil_production_us.parquet`
- **Rows:** 104,909 | **Columns:** 7

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `series_id` | `string` | — | 0 | 0.0% | — | — | `PET.MCRFPAL2.M` |
| `name` | `string` | — | 0 | 0.0% | — | — | `Alabama Field Production of Crude Oil, Monthly` |
| `units` | `string` | — | 0 | 0.0% | — | — | `Thousand Barrels per Day` |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `M` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `202608`, `202607`, `202606` |
| `period_date` | `date` | — | 0 | 0.0% | 1859-01-01 | 2026-08-01 | `2026-08-01`, `2026-07-01`, `2026-06-01` |
| `value` | `double` | see units column per series | 0 | 0.0% | 0.0 | 7729783.0 | `8.0`, `9.0`, `12.0` |

## `Data/processed/eia_curated/natural_gas_production.parquet`
- **Rows:** 103,621 | **Columns:** 9

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `source` | `string` | — | 0 | 0.0% | — | — | `NG` |
| `series_id` | `string` | — | 0 | 0.0% | — | — | `NG.N9011WY2.M`, `NG.N9012MO2.M` |
| `name` | `string` | — | 0 | 0.0% | — | — | `Wyoming Natural Gas Gross Withdrawals from Gas Wells, Monthly`, `Missouri Natural Gas Gross Withdrawals from Oil Wells, Monthly` |
| `units` | `string` | — | 0 | 0.0% | — | — | `Million Cubic Feet` |
| `geography` | `string` | — | 79,951 | 77.16% | — | — |  |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `M` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `202608`, `202607`, `202606` |
| `period_date` | `date` | — | 0 | 0.0% | 1900-01-01 | 2026-08-01 | `2026-08-01`, `2026-07-01`, `2026-06-01` |
| `value` | `double` | see units column per series | 5,063 | 4.89% | -4.0 | 4.7733887E7 | `98100.0`, `93193.0`, `84466.0` |

## `Data/processed/eia_curated/oil_gas_prices.parquet`
- **Rows:** 193,633 | **Columns:** 8

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `source` | `string` | — | 0 | 0.0% | — | — | `NG` |
| `series_id` | `string` | — | 0 | 0.0% | — | — | `NG.N3010SD3.M`, `NG.N3050KS3.M` |
| `name` | `string` | — | 0 | 0.0% | — | — | `South Dakota Price of Natural Gas Delivered to Residential Consumers, Monthly`, `Natural Gas Citygate Price in Kansas, Monthly` |
| `units` | `string` | — | 0 | 0.0% | — | — | `Dollars per Thousand Cubic Feet` |
| `frequency` | `string` | — | 0 | 0.0% | — | — | `M` |
| `period_raw` | `string` | — | 0 | 0.0% | — | — | `202608`, `202607`, `202606` |
| `period_date` | `date` | — | 0 | 0.0% | 1859-01-01 | 2026-10-01 | `2026-08-01`, `2026-07-01`, `2026-06-01` |
| `value` | `double` | see units column per series | 32,054 | 16.55% | -3.26 | 152.45 | `18.07`, `17.77`, `15.26` |

## `Data/processed/goget/field_main.parquet`
- **Rows:** 7,673 | **Columns:** 27

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `unit_id` | `string` | — | 0 | 0.0% | — | — | `L100000321006`, `L100000321014`, `L100000309306` |
| `unit_name` | `string` | — | 0 | 0.0% | — | — | `10097UUU/Athabasca Oil Asset (Alberta, Canada)`, `10103FF/Cold Lake Oil Asset (Alberta, Canada)`, `10159A/Athabasca Oil and Gas Asset (Alberta, Canada)` |
| `unit_name_local_script` | `string` | — | 5,579 | 72.71% | — | — | `25 de Mayo - Medanito Sudeste LP`, `25 de Mayo - Medanito Sudeste RN`, `Mustakillikning 25 yilligi` |
| `fuel_type` | `string` | — | 0 | 0.0% | — | — | `oil`, `oil and gas`, `gas` |
| `country_area` | `string` | — | 0 | 0.0% | — | — | `Canada`, `Norway`, `Argentina` |
| `subnational_unit` | `string` | — | 2,885 | 37.6% | — | — | `Alberta`, `La Pampa`, `Rio Negro` |
| `production_type` | `string` | — | 2,530 | 32.97% | — | — | `unconventional`, `conventional` |
| `status` | `string` | — | 213 | 2.78% | — | — | `operating`, `discovered`, `in-development` |
| `status_detail` | `string` | — | 7,549 | 98.38% | — | — | `ramp up`, `decline`, `complete` |
| `status_year` | `double` | — | 222 | 2.89% | 1973.0 | 2027.0 | `2023.0`, `2020.0`, `2022.0` |
| `discovery_year` | `double` | — | 2,459 | 32.05% | 1887.0 | 2025.0 | `2021.0`, `2023.0`, `1975.0` |
| `fid_year` | `double` | — | 7,017 | 91.45% | 1975.0 | 2026.0 | `2024.0`, `1981.0`, `2023.0` |
| `production_start_year` | `double` | — | 5,301 | 69.09% | 1896.0 | 2027.0 | `2018.0`, `2016.0`, `2007.0` |
| `operator` | `string` | — | 1,273 | 16.59% | — | — | `Canadian Natural Resources`, `Strathcona Resources`, `MEG Energy` |
| `owners` | `string` | — | 3,752 | 48.9% | — | — | `Sval Energi AS [20%]; Equinor Energy AS [30%]; Aker BP ASA [50%]`, `Altmax Holding; Gazprom PJSC; Uzbekneftegaz JSC`, `Petoro AS [20%]; DNO Norge [20%]; Equinor Energy AS [60%]` |
| `parents` | `string` | — | 3,752 | 48.9% | — | — | `Aker BP ASA [50.0%]; Equinor ASA [30.0%]; DNO ASA`, `Altmax Holding; Gazprom PJSC; Government of Uzbekistan; Uzbekneftegaz JSC`, `Equinor ASA [60.0%]; DNO ASA [20.0%]; Petoro AS [20.0%]` |
| `government_unit_id` | `string` | — | 4,053 | 52.82% | — | — | `NPDID: 39073001`, `NPDID: 34833011, NPDID: 38653902`, `NPDID: 42002486` |
| `wiki_url_project` | `string` | — | 5,150 | 67.12% | — | — | `https://www.gem.wiki/Athabasca_Oil_Project_(Canada)`, `https://www.gem.wiki/Cold_Lake_Oil_Project_(Canada)`, `https://www.gem.wiki/Peace_River_Area_2_Oil_Project_(Canada)` |
| `wiki_url_field` | `string` | — | 0 | 0.0% | — | — | `https://www.gem.wiki/10097UUU/Athabasca_Oil_Asset_(Alberta,_Canada)`, `https://www.gem.wiki/10103FF/Cold_Lake_Oil_Asset_(Alberta,_Canada)`, `https://www.gem.wiki/10159A/Athabasca_Oil_and_Gas_Asset_(Alberta,_Canada)` |
| `name_other` | `string` | — | 7,155 | 93.25% | — | — | `Мустакиллик-25, 25 лет Независимости, М-25`, `Røver North`, `Dugong` |
| `latitude` | `double` | decimal degrees (-90..90) | 618 | 8.05% | -53.971 | 75.3661 | `54.534`, `55.668`, `57.222` |
| `longitude` | `double` | decimal degrees (-180..180) | 618 | 8.05% | -152.129 | 174.361 | `-110.3941`, `-110.75`, `-111.032` |
| `location_accuracy` | `string` | — | 617 | 8.04% | — | — | `exact`, `approximate` |
| `onshore_offshore` | `string` | — | 0 | 0.0% | — | — | `onshore`, `unknown`, `offshore` |
| `field_outline_wkt` | `string` | — | 6,563 | 85.53% | — | — | `POLYGON ((2.1826311727593604 58.71625244953658, 2.180688100265388 58.71643261255`, `MULTIPOLYGON (((-67.7454608478854 -38.0953096743384,-67.7566561130628 -38.095435`, `MULTIPOLYGON (((3.80776090484754 55.3441034872457,3.80301235050229 55.3440746498` |
| `basin` | `string` | — | 5,332 | 69.49% | — | — | `Neuquina`, `West Siberian`, `Campos` |
| `blocks` | `string` | — | 5,347 | 69.69% | — | — | `PL359`, `25 de Mayo - Medanito Sud Este LP`, `25 de Mayo - Medanito Sud Este RN` |

## `Data/processed/goget/field_production.parquet`
- **Rows:** 11,834 | **Columns:** 9

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `unit_id` | `string` | — | 0 | 0.0% | — | — | `L100000321006`, `L100000321014`, `L100000321011` |
| `unit_name` | `string` | — | 0 | 0.0% | — | — | `10097UUU/Athabasca Oil Asset (Alberta, Canada)`, `10103FF/Cold Lake Oil Asset (Alberta, Canada)`, `10419YY/Athabasca Oil Asset (Alberta, Canada)` |
| `country_area` | `string` | — | 0 | 0.0% | — | — | `Canada`, `Norway`, `Argentina` |
| `fuel_description` | `string` | — | 0 | 0.0% | — | — | `oil`, `gas`, `NGL` |
| `quantity_original` | `double` | see units_original column | 0 | 0.0% | 0.0 | 5.90973126E8 | `18029.6`, `3290.0`, `7773.7` |
| `units_original` | `string` | — | 0 | 0.0% | — | — | `m³/d`, `million Sm³/y`, `billion Sm³/y` |
| `quantity_converted` | `double` | see units_converted column | 0 | 0.0% | 0.0 | 59000.0 | `41.392`, `7.553`, `17.847` |
| `units_converted` | `string` | — | 0 | 0.0% | — | — | `million bbl/y`, `million m³/y`, `million boe/y` |
| `data_year` | `double` | — | 20 | 0.17% | 1975.0 | 2029.0 | `2023.0`, `2020.0`, `2024.0` |

## `Data/processed/goget/field_reserves.parquet`
- **Rows:** 7,060 | **Columns:** 10
- **Note:** Reserves classification labels are inconsistent across rows and must NOT be summed.

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `unit_id` | `string` | — | 0 | 0.0% | — | — | `L100000318123`, `L100000313899`, `L100000320775` |
| `unit_name` | `string` | — | 0 | 0.0% | — | — | `16/1-34 S (Lillefix) Oil and Gas Field (Norway)`, `16/4-13 S Oil and Gas Field (Norway)`, `25/7-11 S (Norma) Oil and Gas Field (Norway)` |
| `country_area` | `string` | — | 0 | 0.0% | — | — | `Norway`, `Argentina`, `Uzbekistan` |
| `fuel_description` | `string` | — | 0 | 0.0% | — | — | `oil`, `gas`, `NGL` |
| `reserves_classification` | `string` | — | 0 | 0.0% | — | — | `7F`, `recoverable`, `2P reserves` |
| `quantity` | `double` | see units column | 0 | 0.0% | 0.0 | 6.9589817212E11 | `0.86`, `0.09`, `0.03` |
| `units` | `string` | — | 0 | 0.0% | — | — | `million Sm³`, `billion Sm³`, `million tonnes` |
| `quantity_converted` | `double` | see units_converted column | 0 | 0.0% | 0.0 | 6484593.0 | `5.409`, `90.0`, `0.348` |
| `units_converted` | `string` | — | 0 | 0.0% | — | — | `million bbl`, `million m³`, `million boe` |
| `data_year` | `double` | — | 89 | 1.26% | 1938.0 | 2025.0 | `2023.0`, `2021.0`, `2022.0` |

## `Data/processed/goget/gog_fields_map.parquet`
- **Rows:** 7,673 | **Columns:** 14

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `unit_id` | `string` | — | 0 | 0.0% | — | — | `L100000321006`, `L100000321014`, `L100000309306` |
| `unit_name` | `string` | — | 0 | 0.0% | — | — | `10097UUU/Athabasca Oil Asset (Alberta, Canada)`, `10103FF/Cold Lake Oil Asset (Alberta, Canada)`, `10159A/Athabasca Oil and Gas Asset (Alberta, Canada)` |
| `country_area` | `string` | — | 0 | 0.0% | — | — | `Canada`, `Norway`, `Argentina` |
| `fuel_type` | `string` | — | 0 | 0.0% | — | — | `oil`, `oil and gas`, `gas` |
| `status` | `string` | — | 213 | 2.78% | — | — | `operating`, `discovered`, `in-development` |
| `latitude` | `double` | decimal degrees (-90..90) | 618 | 8.05% | -53.971 | 75.3661 | `54.534`, `55.668`, `57.222` |
| `longitude` | `double` | decimal degrees (-180..180) | 618 | 8.05% | -152.129 | 174.361 | `-110.3941`, `-110.75`, `-111.032` |
| `location_accuracy` | `string` | — | 617 | 8.04% | — | — | `exact`, `approximate` |
| `onshore_offshore` | `string` | — | 0 | 0.0% | — | — | `onshore`, `unknown`, `offshore` |
| `has_valid_coords` | `boolean` | boolean flag | 0 | 0.0% | — | — | `False`, `True` |
| `oil_million_bbl_per_y` | `double` | million bbl/y | 2,531 | 32.99% | 0.0 | 518.3 | `41.392`, `7.553`, `17.847` |
| `oil_data_year` | `bigint` | — | 2,531 | 32.99% | 1975 | 2025 | `2023`, `2020`, `2024` |
| `gas_million_m3_per_y` | `double` | million m3/y | 3,100 | 40.4% | 0.0 | 59000.0 | `160.0`, `46.11`, `28.058` |
| `gas_data_year` | `bigint` | — | 3,100 | 40.4% | 1978 | 2026 | `2024`, `2023`, `2025` |

## `Data/processed/goget/project_main.parquet`
- **Rows:** 359 | **Columns:** 28

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `project_id` | `string` | — | 0 | 0.0% | — | — | `L100000312600`, `L100000310966`, `L100000324599` |
| `project_name` | `string` | — | 0 | 0.0% | — | — | `Adrar Oil and Gas Project (Algeria)`, `Agbami Oil and Gas Project (Nigeria)`, `Ahvaz Oil Project (Iran)` |
| `project_local_script` | `string` | — | 253 | 70.47% | — | — | `Akacias`, `Амангельдинская группа месторождений`, `Астраханское` |
| `fuel_type` | `string` | — | 0 | 0.0% | — | — | `oil and gas`, `oil`, `gas` |
| `country_area` | `string` | — | 0 | 0.0% | — | — | `Algeria`, `Nigeria`, `Iran` |
| `subnational_unit` | `string` | — | 225 | 62.67% | — | — | `Rajasthan`, `Meta`, `Alaska` |
| `production_type` | `string` | — | 31 | 8.64% | — | — | `conventional`, `unconventional`, `mixed` |
| `status` | `string` | — | 7 | 1.95% | — | — | `operating`, `in-development`, `discovered` |
| `status_detail` | `string` | — | 339 | 94.43% | — | — | `ramp up`, `actual`, `advanced` |
| `status_year` | `double` | — | 9 | 2.51% | 2013.0 | 2026.0 | `2023.0`, `2024.0`, `2025.0` |
| `discovery_year` | `double` | — | 186 | 51.81% | 1916.0 | 2024.0 | `1980.0`, `1998.0`, `1953.0` |
| `fid_year` | `double` | — | 291 | 81.06% | 1997.0 | 2025.0 | `2024.0`, `2019.0`, `2021.0` |
| `production_start_year` | `double` | — | 203 | 56.55% | 1921.0 | 2026.0 | `2008.0`, `1954.0`, `2021.0` |
| `operator` | `string` | — | 42 | 11.7% | — | — | `China National Petroleum`, `Karoon Oil and Gas Production`, `Vedanta` |
| `owners` | `string` | — | 66 | 18.38% | — | — | `China National Petroleum Corp [70%]`, `National Iranian Oil Co [100%]`, `Oil and Natural Gas Corporation Ltd [30%]; Vedanta Ltd [70%]` |
| `parents` | `string` | — | 66 | 18.38% | — | — | `China National Petroleum Corp [70.0%]`, `National Iranian Oil Co [100.0%]`, `Vedanta Ltd [70.0%]; Oil and Natural Gas Corporation Ltd [30.0%]` |
| `government_unit_id` | `string` | — | 350 | 97.49% | — | — | `Rosnedra License ID: АСТ14553НР, Rosnedra License ID: АСТ14552НР, Rosnedra Licen`, `ANEEL: 1620`, `TX RRC: 1000148164` |
| `units_list_of_i_ds` | `string` | — | 49 | 13.65% | — | — | `L100000312600`, `L100001061482, L100001061483`, `L100000312129, L100000312143` |
| `wiki_url_project` | `string` | — | 0 | 0.0% | — | — | `https://www.gem.wiki/Adrar_Oil_and_Gas_Project_(Algeria)`, `https://www.gem.wiki/Agbami_Oil_and_Gas_Project_(Nigeria)`, `https://www.gem.wiki/Ahvaz_Oil_Project_(Iran)` |
| `name_other` | `string` | — | 296 | 82.45% | — | — | `Adrar Integrated Project`, `Agbami-Ekoli`, `Ahwaz` |
| `latitude` | `double` | decimal degrees (-90..90) | 23 | 6.41% | -49.28 | 71.7327 | `25.824`, `31.2916408`, `26.5646` |
| `longitude` | `double` | decimal degrees (-180..180) | 23 | 6.41% | -151.6202 | 156.461 | `1.799`, `48.7572266`, `73.8344` |
| `location_accuracy` | `string` | — | 23 | 6.41% | — | — | `exact`, `approximate` |
| `project_location_type` | `string` | — | 23 | 6.41% | — | — | `project level location`, `location derived from fields` |
| `onshore_offshore` | `string` | — | 0 | 0.0% | — | — | `onshore`, `offshore`, `unknown` |
| `project_outline_wkt` | `string` | — | 324 | 90.25% | — | — | `MULTIPOLYGON (((48.4920330296193 31.496375489121,48.5243481209254 31.48535315450`, `MULTIPOLYGON (((105.351969 4.864219,105.351939 4.713061,105.392061 4.666669,105.`, `MULTIPOLYGON (((-64.5064445412703 8.68360588680504,-63.9917145642133 8.669879754` |
| `basin` | `string` | — | 239 | 66.57% | — | — | `Rajasthan`, `Chu-Sarysu`, `Surat` |
| `blocks` | `string` | — | 140 | 39.0% | — | — | `OML 127; OML 128; PML 52`, `RJ-ON-90/1`, `Cpo 9` |

## `Data/processed/goget/project_production.parquet`
- **Rows:** 331 | **Columns:** 7

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `project_id` | `string` | — | 0 | 0.0% | — | — | `L100000310966`, `L100000324599`, `L100000314030` |
| `project_name` | `string` | — | 0 | 0.0% | — | — | `Agbami Oil and Gas Project (Nigeria)`, `Ahvaz Oil Project (Iran)`, `Aishwariya Barmer Hill Oil Project (Rajasthan, India)` |
| `country_area` | `string` | — | 0 | 0.0% | — | — | `Nigeria`, `Iran`, `India` |
| `fuel_description` | `string` | — | 0 | 0.0% | — | — | `condensate`, `oil`, `gas` |
| `quantity_converted` | `double` | see units_converted column | 0 | 0.0% | 0.0 | 259880.0 | `32.785`, `365.0`, `4.757` |
| `units_converted` | `string` | — | 0 | 0.0% | — | — | `million bbl/y`, `million m³/y`, `million boe/y` |
| `data_source_type` | `string` | — | 0 | 0.0% | — | — | `project level production`, `production summed from fields` |

## `Data/processed/goget/project_reserves.parquet`
- **Rows:** 431 | **Columns:** 8

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `project_id` | `string` | — | 0 | 0.0% | — | — | `L100000312464`, `L100000318288`, `L100000314110` |
| `project_name` | `string` | — | 0 | 0.0% | — | — | `North Field Oil and Gas Project (Qatar)`, `Galkynysh Oil and Gas Project (Turkmenistan)`, `South Pars Oil and Gas Project (Iran)` |
| `country_area` | `string` | — | 0 | 0.0% | — | — | `Qatar`, `Turkmenistan`, `Iran` |
| `fuel_description` | `string` | — | 0 | 0.0% | — | — | `gas`, `gas and condensate`, `oil` |
| `reserves_classification` | `string` | — | 0 | 0.0% | — | — | `confirmed reserves`, `gas in place`, `estimated recoverable reserves` |
| `quantity_converted` | `double` | see units_converted column | 0 | 0.0% | 0.0 | 4.983792E7 | `49837920.0`, `27400000.0`, `14000000.0` |
| `units_converted` | `string` | — | 0 | 0.0% | — | — | `million m³`, `million bbl`, `million boe` |
| `data_source_type` | `string` | — | 0 | 0.0% | — | — | `project level reserves`, `reserves summed from fields` |

## `Data/processed/kaggle/oil_gas_1932_2014.parquet`
- **Rows:** 15,521 | **Columns:** 41
- **Note:** Numeric production/value units are UNVERIFIED.

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `cty_name` | `string` | — | 0 | 0.0% | — | — | `Afghanistan`, `Albania`, `Algeria` |
| `iso3numeric` | `string` | — | 0 | 0.0% | — | — | `4`, `8`, `12` |
| `id` | `string` | — | 0 | 0.0% | — | — | `AFG`, `ALB`, `DZA` |
| `year` | `bigint` | UNVERIFIED | 0 | 0.0% | 1932 | 2014 | `1932`, `1933`, `1934` |
| `eiacty` | `string` | — | 1,267 | 8.16% | — | — | `Afghanistan`, `Albania`, `Algeria` |
| `oil_prod32_14` | `double` | UNVERIFIED | 5,418 | 34.91% | 0.0 | 6.16E8 | `0.0`, `1366.0`, `5601.0` |
| `oil_price_2000` | `double` | UNVERIFIED | 18 | 0.12% | 7.879107 | 85.1707083947 | `10.86086`, `8.815239`, `12.71579` |
| `oil_price_nom` | `double` | UNVERIFIED | 0 | 0.0% | 0.67 | 111.669702381 | `0.87`, `0.67`, `1.0` |
| `oil_value_nom` | `double` | UNVERIFIED | 5,418 | 34.91% | 0.0 | 4.04436922209676E11 | `0.0`, `10012.78`, `39823.6701` |
| `oil_value_2000` | `double` | UNVERIFIED | 5,418 | 34.91% | 0.0 | 3.40195794887621E11 | `0.0`, `128694.34144224`, `499304.476520728` |
| `oil_value_2014` | `double` | UNVERIFIED | 5,418 | 34.91% | 0.0 | 4.67692170142369E11 | `0.0`, `176925.572681011`, `686430.572320622` |
| `gas_prod55_14` | `double` | UNVERIFIED | 6,709 | 43.23% | 0.0 | 5605.1218159943 | `0.0`, `3.4119759207`, `10.0463735443` |
| `gas_price_2000_mboe` | `double` | UNVERIFIED | 0 | 0.0% | 0.0 | 4.87732008760436E7 | `0.0`, `12384826.4999508`, `13319530.6022402` |
| `gas_price_2000` | `double` | UNVERIFIED | 4,301 | 27.71% | 1.9950521355 | 9.0090390295 | `2.2876371308`, `2.4602890295`, `2.373964135` |
| `gas_price_nom` | `double` | UNVERIFIED | 0 | 0.0% | 0.05 | 7.96 | `0.06`, `0.05`, `0.07` |
| `gas_value_nom` | `double` | UNVERIFIED | 6,709 | 43.23% | 0.0 | 2.44534763223814E11 | `0.0`, `10364661.7368517`, `30369292.9121425` |
| `gas_value_2000` | `double` | UNVERIFIED | 6,709 | 43.23% | 0.0 | 2.15611296605943E11 | `0.0`, `53418906.9`, `150246185.04` |
| `gas_value_2014` | `double` | UNVERIFIED | 6,709 | 43.23% | 0.0 | 2.96416701006415E11 | `0.0`, `73438898.6287945`, `206554476.548371` |
| `oil_gas_value_nom` | `double` | UNVERIFIED | 5,287 | 34.06% | 0.0 | 5.50351386306337E11 | `0.0`, `10364661.7368517`, `30369292.9121425` |
| `oil_gas_value_2000` | `double` | UNVERIFIED | 5,287 | 34.06% | 0.0 | 4.43215765311235E11 | `0.0`, `53418906.9`, `150246185.04` |
| `oil_gas_value_2014` | `double` | UNVERIFIED | 5,287 | 34.06% | 0.0 | 6.09321297425787E11 | `0.0`, `73438898.6287945`, `206554476.548371` |
| `oil_gas_value_pop_nom` | `double` | UNVERIFIED | 5,449 | 35.11% | 0.0 | 48037.6936598213 | `0.0`, `1.0139660639`, `2.9017733919` |
| `oil_gas_value_pop_2000` | `double` | UNVERIFIED | 5,449 | 35.11% | 0.0 | 70179.970478047 | `0.0`, `5.2259263393`, `14.3559609126` |
| `oil_gas_value_pop_2014` | `double` | UNVERIFIED | 5,449 | 35.11% | 0.0 | 96481.5649889137 | `0.0`, `7.1844651444`, `19.7361949048` |
| `oil_exports` | `double` | UNVERIFIED | 11,011 | 70.94% | 0.0 | 7477.62125 | `0.0`, `3.66`, `8.99661` |
| `net_oil_exports` | `double` | UNVERIFIED | 11,011 | 70.94% | -11448.42466 | 7477.62125 | `0.0`, `-11.30901`, `-5.0` |
| `net_oil_exports_mt` | `double` | UNVERIFIED | 11,011 | 70.94% | -5.70131548068E8 | 3.7238553825E8 | `0.0`, `-563188.698`, `-249000.0` |
| `net_oil_exports_value` | `double` | UNVERIFIED | 11,011 | 70.94% | -3.19845512540333E11 | 2.32459119124019E11 | `0.0`, `-96532258.9794675`, `-36525805.5` |
| `net_oil_exports_value_pop` | `double` | UNVERIFIED | 11,016 | 70.97% | -7760.6602722907 | 24436.0949489372 | `0.0`, `-29.6924213289`, `-11.3416109483` |
| `gas_exports` | `double` | UNVERIFIED | 11,503 | 74.11% | 0.0 | 8401.79165 | `0.0`, `1083.0`, `1158.0` |
| `net_gas_exports_bcf` | `double` | UNVERIFIED | 11,505 | 74.13% | -4337.49425 | 7010.38065 | `0.0`, `1083.0`, `1158.0` |
| `net_gas_exports_mboe` | `double` | UNVERIFIED | 11,505 | 74.13% | -810.2710764014 | 1309.5829868269 | `0.0`, `202.3111790276`, `216.3216484893` |
| `net_gas_exports_value` | `double` | UNVERIFIED | 11,641 | 75.0% | -3.29094348590389E10 | 6.28107464713419E10 | `0.0`, `3556075358.79707`, `4213344854.95441` |
| `net_gas_exports_value_pop` | `double` | UNVERIFIED | 11,646 | 75.03% | -918.095672047 | 11205.5173489458 | `0.0`, `140.3525552582`, `162.8898246634` |
| `net_oil_gas_exports_value_pop` | `double` | UNVERIFIED | 11,646 | 75.03% | -7760.6602722907 | 32331.4637215928 | `0.0`, `-29.6924213289`, `-11.3416109483` |
| `population` | `double` | UNVERIFIED | 2,620 | 16.88% | 25101.0 | 1.36427E9 | `8774440.0`, `8953544.0`, `9141783.0` |
| `pop_maddison` | `double` | UNVERIFIED | 3,717 | 23.95% | 25101.0 | 1.3314E9 | `8150368.0`, `8284473.0`, `8425333.0` |
| `sovereign` | `bigint` | UNVERIFIED | 0 | 0.0% | 0 | 1 | `1`, `0` |
| `mult_nom_2000` | `double` | UNVERIFIED | 0 | 0.0% | 0.7273925385 | 13.280064 | `12.599874`, `13.280064`, `12.853008` |
| `mult_nom_2014` | `double` | UNVERIFIED | 0 | 0.0% | 1.0 | 18.25708032 | `17.32197312`, `18.25708032`, `17.66997504` |
| `mult_2000_2014` | `double` | UNVERIFIED | 0 | 0.0% | 1.3747735192 | 1.3747735192 | `1.3747735192` |

## `Data/processed/volve/daily.parquet`
- **Rows:** 15,634 | **Columns:** 31
- **Note:** Null oil/gas/water volumes belong to water injection rows (F-4, F-5).

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `dateprd` | `date` | — | 0 | 0.0% | 2007-09-01 | 2016-12-01 | `2014-04-07`, `2014-04-08`, `2014-04-09` |
| `well_bore_code` | `string` | — | 0 | 0.0% | — | — | `NO 15/9-F-1 C` |
| `npd_well_bore_code` | `string` | — | 0 | 0.0% | — | — | `7405` |
| `npd_well_bore_name` | `string` | — | 0 | 0.0% | — | — | `15/9-F-1 C` |
| `npd_field_code` | `bigint` | — | 0 | 0.0% | 3420717 | 3420717 | `3420717` |
| `npd_field_name` | `string` | — | 0 | 0.0% | — | — | `VOLVE` |
| `npd_facility_code` | `bigint` | — | 0 | 0.0% | 369304 | 369304 | `369304` |
| `npd_facility_name` | `string` | — | 0 | 0.0% | — | — | `MÆRSK INSPIRER` |
| `on_stream_hrs` | `double` | hrs (assumed same as monthly, UNVERIFIED) | 285 | 1.82% | 0.0 | 25.0 | `0.0`, `11.5`, `24.0` |
| `avg_downhole_pressure` | `double` | UNVERIFIED (bar assumed) | 6,654 | 42.56% | 0.0 | 397.58855 | `0.0`, `310.37614`, `303.50078` |
| `avg_downhole_temperature` | `double` | UNVERIFIED (degC assumed) | 6,654 | 42.56% | 0.0 | 108.50217791666667 | `0.0`, `96.87589`, `96.92339` |
| `avg_dp_tubing` | `double` | UNVERIFIED | 6,654 | 42.56% | 0.0 | 345.90677 | `0.0`, `277.27826`, `281.44744` |
| `avg_annulus_press` | `double` | UNVERIFIED | 7,744 | 49.53% | 0.0 | 30.019828125 | `0.0` |
| `avg_choke_size_p` | `double` | UNVERIFIED (see avg_choke_uom) | 6,715 | 42.95% | 0.0 | 100.0 | `0.0`, `1.0030591666666666`, `0.9790077083333333` |
| `avg_choke_uom` | `string` | — | 6,473 | 41.4% | — | — | `%` |
| `avg_whp_p` | `double` | UNVERIFIED | 6,479 | 41.44% | 0.0 | 137.31103 | `0.0`, `33.09788`, `22.05334` |
| `avg_wht_p` | `double` | UNVERIFIED | 6,488 | 41.5% | 0.0 | 93.50958395833334 | `0.0`, `10.47992`, `8.70429` |
| `dp_choke_size` | `double` | UNVERIFIED | 294 | 1.88% | 0.0 | 125.71857 | `0.0`, `33.07195`, `22.05334` |
| `bore_oil_vol` | `double` | Sm3 (assumed same as monthly, UNVERIFIED) | 6,473 | 41.4% | 0.0 | 5901.84 | `0.0`, `631.47`, `1166.46` |
| `bore_gas_vol` | `double` | Sm3 (assumed same as monthly, UNVERIFIED) | 6,473 | 41.4% | 0.0 | 851131.52 | `0.0`, `90439.09`, `165720.39` |
| `bore_wat_vol` | `double` | Sm3 (assumed same as monthly, UNVERIFIED) | 6,473 | 41.4% | -457.84 | 8019.74 | `0.0`, `93.31`, `100.42` |
| `bore_wi_vol` | `double` | Sm3 (assumed same as monthly, UNVERIFIED) | 9,928 | 63.5% | 0.0 | 10013.6 |  |
| `flow_kind` | `string` | — | 0 | 0.0% | — | — | `production` |
| `well_type` | `string` | — | 0 | 0.0% | — | — | `WI`, `OP` |
| `is_producer` | `boolean` | boolean flag | 0 | 0.0% | — | — | `False`, `True` |
| `is_injector` | `boolean` | boolean flag | 0 | 0.0% | — | — | `True`, `False` |
| `flag_zero_pressure_onstream` | `boolean` | boolean flag | 0 | 0.0% | — | — | `False` |
| `flag_zero_temp_onstream` | `boolean` | boolean flag | 0 | 0.0% | — | — | `False` |
| `flag_negative_volume` | `boolean` | boolean flag | 0 | 0.0% | — | — | `False` |
| `flag_onstream_gt_24` | `boolean` | boolean flag | 0 | 0.0% | — | — | `False`, `True` |
| `is_invalid` | `boolean` | boolean flag | 0 | 0.0% | — | — | `False`, `True` |

## `Data/processed/volve/monthly.parquet`
- **Rows:** 526 | **Columns:** 9
- **Note:** Null oil/gas/water volumes belong to water injection rows (F-4, F-5).

| Column | Dtype | Unit | Nulls | Null % | Min | Max | Examples |
|---|---|---|---:|---:|---|---|---|
| `wellbore_name` | `string` | — | 0 | 0.0% | — | — | `15/9-F-1 C`, `15/9-F-11`, `15/9-F-12` |
| `npd_code` | `string` | — | 0 | 0.0% | — | — | `7405`, `7078`, `5599` |
| `year` | `bigint` | — | 0 | 0.0% | 2007 | 2016 | `2014`, `2015`, `2016` |
| `month` | `bigint` | — | 0 | 0.0% | 1 | 12 | `4`, `5`, `6` |
| `on_stream` | `double` | hrs | 11 | 2.09% | 0.0 | 745.0 | `227.5`, `733.83334`, `705.91666` |
| `oil` | `double` | Sm3 | 215 | 40.87% | 0.0 | 166439.67 | `11142.47`, `24901.95`, `19617.76` |
| `gas` | `double` | Sm3 | 215 | 40.87% | 0.0 | 2.410636174E7 | `1597936.65`, `3496229.65`, `2886661.69` |
| `water` | `double` | Sm3 | 215 | 40.87% | 0.0 | 155365.68 | `0.0`, `783.48`, `2068.48` |
| `wi` | `double` | Sm3 | 325 | 61.79% | 0.0 | 270199.399829583 | `0.0`, `29752.6868934256`, `221337.106474167` |
