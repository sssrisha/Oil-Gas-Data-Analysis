# Setup Report

## Verified Environment
- **Python:** `3.12.10` (`.venv` created from `%LOCALAPPDATA%\Programs\Python\Python312\python.exe`)
- **Java (`JAVA_HOME`):** `openjdk version "17.0.20.1" 2026-08-18` (`OpenJDK Runtime Environment Temurin-17.0.20.1+1`) at `C:/Program Files/Eclipse Adoptium/jdk-17.0.20.101-hotspot`
- **Hadoop (`HADOOP_HOME`):** `tools/hadoop` (`winutils.exe` and `hadoop.dll` from Hadoop 3.3.6)
- **PySpark:** `4.3.0`
- **Other installed packages (from `requirements.txt`):** `pandas 3.1.2`, `openpyxl 3.1.5`, `pyarrow 26.0.1`, `pyyaml 6.0.4`, `pymongo 4.20.2`, `streamlit 1.68.0`, `plotly 7.2.0`, `scikit-learn 1.9.1`, `pytest 9.2.0`

## Smoke Test Verification
Command run from repository root:
```powershell
.venv\Scripts\python -m src.ingest.smoke_test
```
Verified output:
- `Rows read back: 3`
- `Spark version: 4.3.0`
- `Python version: 3.12.10`
- `Cleaned up: C:\Users\Shrisha S S\Downloads\BDA PORJECT\Data\processed\_smoke`
