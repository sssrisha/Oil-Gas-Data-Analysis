import json
import pandas as pd
from collections import Counter
from pathlib import Path
import xml.etree.ElementTree as ET

RAW = Path(r"C:\Users\Shrisha S S\Downloads\BDA PORJECT\data\raw")
xlsx = next(RAW.rglob("Volve production data.xlsx"))

# ---- Volve daily ----
daily = pd.read_excel(xlsx, sheet_name="Daily Production Data")
print("DATE RANGE:", daily["DATEPRD"].min(), "to", daily["DATEPRD"].max())
print("WELLS:", daily["NPD_WELL_BORE_NAME"].nunique())
per_well = daily.groupby(["NPD_WELL_BORE_NAME", "WELL_TYPE", "FLOW_KIND"]).agg(
    rows=("DATEPRD", "count"),
    first=("DATEPRD", "min"),
    last=("DATEPRD", "max"),
    oil_nulls=("BORE_OIL_VOL", lambda s: int(s.isna().sum())),
    pressure_nulls=("AVG_DOWNHOLE_PRESSURE", lambda s: int(s.isna().sum())),
)
print(per_well.to_string())
print("DUPLICATE (well, date) keys:",
      int(daily.duplicated(["NPD_WELL_BORE_NAME", "DATEPRD"]).sum()))
print("CHOKE UNITS:\n", daily["AVG_CHOKE_UOM"].value_counts(dropna=False))
num = ["ON_STREAM_HRS", "AVG_DOWNHOLE_PRESSURE", "AVG_DOWNHOLE_TEMPERATURE",
       "AVG_WHP_P", "BORE_OIL_VOL", "BORE_GAS_VOL", "BORE_WAT_VOL", "BORE_WI_VOL"]
print(daily[num].describe().T.to_string())
print("NEGATIVE VALUES:\n", (daily[num] < 0).sum())

# ---- Volve monthly ----
monthly = pd.read_excel(xlsx, sheet_name="Monthly Production Data")
print("\nMONTHLY HEAD:\n", monthly.head(6).to_string())
for c in ["On Stream", "Oil", "Gas", "Water", "WI"]:
    bad = monthly[c][pd.to_numeric(monthly[c], errors="coerce").isna() & monthly[c].notna()]
    print(c, "non-numeric values:", list(bad.unique()[:8]))
print("BLANK-NAME ROW:\n", monthly[monthly["Wellbore name"].isna()].to_string())

# ---- EIA ----
for name in ["NG", "PET", "SEDS"]:
    f = next(RAW.rglob(f"{name}.txt"))
    n, freq = 0, Counter()
    with open(f, encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            d = json.loads(line)
            if "series_id" in d:
                n += 1
                freq[d.get("f")] += 1
    print(f"\n{name}: {n} series, frequencies: {dict(freq)}")

# ---- WITSML Well B: which object types are in the XML files? ----
wb = RAW / "NA-NA-EnergisticsWell2016-B"
tags = Counter()
for x in wb.rglob("*.xml"):
    try:
        tags[ET.parse(x).getroot().tag.split("}")[-1]] += 1
    except ET.ParseError:
        tags["PARSE_ERROR"] += 1
print("\nWITSML ROOT TAGS:", tags.most_common())