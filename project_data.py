import zipfile
from pathlib import Path
import pandas as pd

PROJECT_DIR = Path(r"C:\Users\Shrisha S S\Downloads\BDA PORJECT")
DATA_DIR = PROJECT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

WANTED = ["Volve_Production_data", "PET", "NG", "SEDS","INTL",
          "NA-NA-EnergisticsWell2016-B"]

# Search the whole project folder (all subfolders), ignoring already-extracted data
zips = [z for z in PROJECT_DIR.rglob("*.zip") if RAW_DIR not in z.parents]
print("Zips found:", [z.name for z in zips])

# 1. Unzip only the wanted archives
for z in zips:
    if z.stem not in WANTED:
        print(f"Skipped (not in WANTED): {z.name}")
        continue
    target = RAW_DIR / z.stem
    if not target.exists():
        with zipfile.ZipFile(z) as zf:
            zf.extractall(target)
        print(f"Extracted {z.name}")
    else:
        print(f"Already extracted: {z.name}")

# 2. Inventory
rows = []
for p in RAW_DIR.rglob("*"):
    if p.is_file():
        rows.append({"path": str(p.relative_to(RAW_DIR)),
                     "ext": p.suffix.lower(),
                     "size_mb": round(p.stat().st_size / 1e6, 3)})

if not rows:
    raise SystemExit("No files found in data/raw.")

inv = pd.DataFrame(rows)
print("\n=== FILE INVENTORY BY EXTENSION ===")
print(inv.groupby("ext").agg(files=("path", "count"), total_mb=("size_mb", "sum")))
inv.to_csv(DATA_DIR / "file_inventory.csv", index=False)
print("\nFiles per archive:")
print(inv.assign(archive=inv["path"].str.split("\\").str[0])
         .groupby("archive").agg(files=("path", "count"), total_mb=("size_mb", "sum")))

# 3. Profile tabular files
def profile(df, name):
    print(f"\n=== {name} ===")
    print("shape:", df.shape)
    print(df.dtypes)
    nulls = df.isna().sum()
    print("nulls:\n", nulls[nulls > 0])
    print("duplicate rows:", df.duplicated().sum())

for p in RAW_DIR.rglob("*"):
    if p.suffix.lower() in (".xlsx", ".xls"):
        for sheet, df in pd.read_excel(p, sheet_name=None).items():
            profile(df, f"{p.name} [{sheet}]")
    elif p.suffix.lower() == ".csv":
        profile(pd.read_csv(p), p.name)

# 4. Peek at text/JSON files (EIA bulk files, etc.) without loading them fully
for p in RAW_DIR.rglob("*"):
    if p.suffix.lower() in (".txt", ".json") and p.stat().st_size > 0:
        with open(p, "r", encoding="utf-8", errors="replace") as f:
            first = f.readline()[:400]
        print(f"\n--- First line of {p.name} ({round(p.stat().st_size/1e6, 1)} MB) ---")
        print(first)