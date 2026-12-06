"""Spark smoke test: verify Java 17/21, Python, Spark, and Parquet round-trip."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from src.common.config import get_path_builder, load_config
from src.common.spark_session import configure_java_env, get_spark_session


def check_java_version(java_home: Path) -> tuple[int, str]:
    """Run java -version from JAVA_HOME and ensure major version is 17 or 21."""
    java_exe = java_home / "bin" / ("java.exe" if os.name == "nt" else "java")
    proc = subprocess.run(
        [str(java_exe), "-version"],
        capture_output=True,
        text=True,
        check=True,
    )
    output = (proc.stderr or proc.stdout).strip()
    match = re.search(r'version "(\d+)', output)
    if not match:
        raise RuntimeError(f"Could not parse Java version from output:\n{output}")
    major = int(match.group(1))
    if major not in (17, 21):
        raise RuntimeError(
            f"Unsupported Java major version {major}. Spark requires Java 17 or 21.\n{output}"
        )
    return major, output


def main() -> None:
    cfg = load_config()
    java_home = configure_java_env(cfg)
    _, java_version_output = check_java_version(java_home)
    print("Java -version output:")
    print(java_version_output)

    spark = get_spark_session(cfg)
    try:
        build_path = get_path_builder(cfg)
        smoke_path = build_path("processed_dir", "_smoke")

        rows = [
            (1, "alpha", 10.5),
            (2, "beta", 20.0),
            (3, "gamma", 30.25),
        ]
        df = spark.createDataFrame(rows, ["id", "label", "value"])
        df.write.mode("overwrite").parquet(smoke_path)

        df_read = spark.read.parquet(smoke_path)
        count = df_read.count()

        print(f"Smoke Parquet path: {smoke_path}")
        print(f"Rows read back: {count}")
        print(f"Spark version: {spark.version}")
        print(f"Python version: {sys.version.split()[0]}")
    finally:
        spark.stop()
        if cfg.get("storage_backend", "local") == "local":
            local_smoke = Path(get_path_builder(cfg)("processed_dir", "_smoke"))
            if local_smoke.exists():
                shutil.rmtree(local_smoke)
                print(f"Cleaned up: {local_smoke}")


if __name__ == "__main__":
    main()
