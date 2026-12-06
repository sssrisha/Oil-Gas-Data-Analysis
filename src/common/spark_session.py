"""SparkSession factory configured from config/config.yaml."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession


def configure_java_env(cfg: dict[str, Any]) -> Path:
    """Set JAVA_HOME and prepend its bin directory to PATH from config."""
    java_home = cfg.get("java_home", "")
    if not java_home or java_home == "SET_ME":
        raise RuntimeError(
            "config/config.yaml 'java_home' is not set (value is 'SET_ME'). "
            "Set it to a JDK 17 or JDK 21 installation path."
        )
    java_home_path = Path(java_home)
    java_bin = java_home_path / "bin"
    if not (java_bin / "java.exe").exists() and not (java_bin / "java").exists():
        raise FileNotFoundError(
            f"java executable not found under configured java_home: {java_bin}"
        )

    os.environ["JAVA_HOME"] = str(java_home_path)
    current_path = os.environ.get("PATH", "")
    os.environ["PATH"] = f"{java_bin}{os.pathsep}{current_path}"
    return java_home_path


def configure_hadoop_env(cfg: dict[str, Any]) -> Path | None:
    """On Windows, set HADOOP_HOME and prepend its bin directory to PATH from config."""
    if os.name != "nt":
        return None
    hadoop_home = cfg.get("hadoop_home", "")
    if not hadoop_home:
        return None
    repo_root = Path(cfg.get("_repo_root", Path(__file__).resolve().parents[2]))
    hadoop_path = Path(hadoop_home)
    if not hadoop_path.is_absolute():
        hadoop_path = (repo_root / hadoop_path).resolve()
    hadoop_bin = hadoop_path / "bin"
    if not (hadoop_bin / "winutils.exe").exists():
        raise FileNotFoundError(
            f"winutils.exe not found under configured hadoop_home: {hadoop_bin}"
        )
    os.environ["HADOOP_HOME"] = str(hadoop_path)
    current_path = os.environ.get("PATH", "")
    os.environ["PATH"] = f"{hadoop_bin}{os.pathsep}{current_path}"
    return hadoop_path


def get_spark_session(cfg: dict[str, Any], app_name: str = "oilgas-bda") -> SparkSession:
    """Create or retrieve a SparkSession using settings from config/config.yaml."""
    configure_java_env(cfg)
    configure_hadoop_env(cfg)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark_cfg = cfg.get("spark", {})
    master = spark_cfg.get("master", "local[*]")
    driver_memory = spark_cfg.get("driver_memory", "4g")
    shuffle_partitions = str(spark_cfg.get("shuffle_partitions", 8))

    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .getOrCreate()
    )
