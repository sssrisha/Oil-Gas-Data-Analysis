# Research notes (facts gathered before implementation)
Status key: VERIFIED = measured from the actual files by the team; UNVERIFIED = needs checking. The agent's own profile (reports/data_profile.md) supersedes anything here.

## Sources and licences
- Equinor Volve (production xlsx, WITSML drilling data): Equinor Open Data Licence. Credit Equinor; no resale; data provided as-is.
- EIA bulk files PET, NG, SEDS, INTL: U.S. EIA open data. Cite EIA; check its copyright and reuse policy.
- WITSML sample wells (Energistics, Well B): excluded from this project (removed by user).
- GOGET (Global Energy Monitor, March 2026 release): CC BY 4.0. Cite "Global Oil and Gas Extraction Tracker, Global Energy Monitor, March 2026 Release", link the licence, state that the data was modified.
- Kaggle "Oil and Gas 1932-2014" CSV: source page, author and licence UNVERIFIED; record them before use in the report.

## Verified dataset facts (from manual profiling; re-verify with profile_all)
- Volve "Volve production data.xlsx": Daily sheet 15,634 rows x 24 columns; 7 wellbores (F-1 C, F-11, F-12, F-14, F-15 D producers; F-4 injector; F-5 mostly injector); dates 2007-09-01 to 2016-12-01; no duplicate (well,date). All 6,473 null oil/gas/water rows are injection rows (F-4: 3,327; F-5: 3,146). 25th percentile of downhole pressure and temperature is 0 (zeros need checking against ON_STREAM_HRS). 4 negative water volumes; ON_STREAM_HRS max 25. Monthly sheet 527 x 10; its first data row is a units row (hrs, Sm3); GI is empty.
- EIA: JSON lines, one series per line with nested data array. Series counts: NG 16,094; PET 181,216; SEDS 48,046 (all annual); INTL not yet counted. INTL includes trade flows (e.g. "Japan petroleum and other liquids gross imports, Saudi Arabia") as well as other measures, so production must be filtered by series name and units.
- WITSML Well B: 3,398 XML files by root tag: messages 3,364; logs 27; trajectorys 3; mudLogs 2; wells 1; wellbores 1. Log channels UNVERIFIED.
- GOGET: sheet "Field-level main data" 7,673 x 27 (95 countries; 7,055 rows with coordinates); "Field-level production data" 11,834 x 9 (6,045 fields; converted units million bbl/y, million m3/y, million boe/y; data years mostly 2022-2025); "Field-level reserves data" 7,060 x 10 (classification labels very inconsistent; do not sum). Project-level sheets are not used.
- Kaggle CSV: 3.8 MB; 15,521 rows x 41 columns; 187 countries; years 1932-2014; oil production non-null in 10,103 rows, gas in 8,812. Units UNVERIFIED (values look like tonnes per year).

## Known caveats
- Volve is one Norwegian field with only 5 true producers; "top 10 wells" becomes top 5; wells have different observation periods.
- Do not add quantities with different units. Do not interpret correlation as causation. An anomaly is not necessarily a failure.
