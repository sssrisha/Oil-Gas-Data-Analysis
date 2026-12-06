"""Configuration loader and storage path builder."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = REPO_ROOT / "config" / "config.yaml"


def load_config(config_path: str | Path | None = None) -> dict[str, Any]:
    """Load YAML configuration and resolve local directory paths."""
    path = Path(config_path) if config_path is not None else DEFAULT_CONFIG_PATH
    with path.open("r", encoding="utf-8") as f:
        cfg: dict[str, Any] = yaml.safe_load(f)

    backend = cfg.get("storage_backend", "local")
    cfg["storage_backend"] = backend
    if backend not in ("local", "hdfs"):
        raise ValueError(f"Unsupported storage_backend: {backend!r}. Expected 'local' or 'hdfs'.")
    if backend == "hdfs" and not cfg.get("hdfs_uri"):
        raise ValueError("hdfs_uri must be non-empty when storage_backend is 'hdfs'.")

    cfg["_repo_root"] = str(REPO_ROOT)
    for key in ("raw_dir", "processed_dir", "quarantine_dir", "reports_dir"):
        if key in cfg and cfg[key]:
            p = Path(cfg[key])
            cfg[f"_{key}_abs"] = str(p if p.is_absolute() else (REPO_ROOT / p).resolve())
    return cfg


def get_path_builder(cfg: dict[str, Any]) -> Callable[[str, str], str]:
    """Return a function build_path(area_key, *parts) -> str for local or hdfs."""
    backend = cfg.get("storage_backend", "local")

    def build_path(area_key: str, *parts: str) -> str:
        base = cfg.get(area_key)
        if base is None:
            raise KeyError(f"Unknown config path key: {area_key!r}")
        rel = "/".join(p.strip("/\\") for p in parts if p)
        if backend == "hdfs":
            uri = cfg["hdfs_uri"].rstrip("/")
            base_clean = base.strip("/\\")
            return f"{uri}/{base_clean}/{rel}" if rel else f"{uri}/{base_clean}"
        base_path = Path(base)
        if not base_path.is_absolute():
            base_path = (REPO_ROOT / base_path).resolve()
        return str(base_path.joinpath(*parts)) if parts else str(base_path)

    return build_path


def resolve_source_path(cfg: dict[str, Any], source_name: str) -> Path:
    """Resolve a configured raw source path relative to the repository root."""
    sources = cfg.get("sources", {})
    if source_name not in sources:
        raise KeyError(f"Unknown source {source_name!r} in config.yaml")
    p = Path(sources[source_name])
    return p if p.is_absolute() else (REPO_ROOT / p).resolve()


def resolve_data_path(relative_subpath: str, cfg: dict[str, Any] | None = None) -> str:
    """Resolve a relative data path for the configured storage_backend ('local' or 'hdfs')."""
    active_cfg = cfg if cfg is not None else load_config()
    backend = active_cfg.get("storage_backend", "local")
    clean_rel = relative_subpath.replace("\\", "/").lstrip("/")
    if backend == "hdfs":
        uri = active_cfg["hdfs_uri"].rstrip("/")
        return f"{uri}/{clean_rel}" if clean_rel else uri
    return str((REPO_ROOT / clean_rel).resolve())
