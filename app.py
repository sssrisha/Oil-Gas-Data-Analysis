"""Interactive Oil & Gas dashboard (Streamlit + Plotly).

Run from the repository root:

    python -m streamlit run app.py
"""

from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.express as px
import pyarrow.dataset as ds
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from src.analytics.nl_query_translator import translate_natural_language
from src.common.config import get_path_builder, load_config, resolve_data_path
from src.common.spark_session import get_spark_session

PANDAS_MAX_BYTES = 50 * 1024 * 1024
PREVIEW_ROWS = 100
SQL_DISPLAY_ROWS = 2000
QUERY_VIEW_ALIASES = {
    "gog_fields_map": "goget_gog_fields_map",
    "eia_prices": "eia_curated_oil_gas_prices",
    "kaggle_oil_gas": "kaggle_oil_gas_1932_2014",
}

PAGES = [
    "Dataset Catalogue & Explorer",
    "Volve Field Production & Operations",
    "Global Fields Map",
    "Country & Market Trends",
    "Anomaly Detection & Quarantine",
    "Live Spark SQL Query Runner",
]

FUEL_COLORS = {
    "oil": "#E8A317",
    "gas": "#4FC3F7",
    "oil and gas": "#E85D04",
    "gas and condensate": "#80CBC4",
}

VOLVE_METRICS = [
    ("bore_oil_vol", "Oil volume", "Sm3 (assumed, UNVERIFIED)"),
    ("bore_gas_vol", "Gas volume", "Sm3 (assumed, UNVERIFIED)"),
    ("bore_wat_vol", "Water volume", "Sm3 (assumed, UNVERIFIED)"),
    ("avg_downhole_pressure", "Downhole pressure", "UNVERIFIED (bar assumed)"),
    ("avg_downhole_temperature", "Downhole temperature", "UNVERIFIED (degC assumed)"),
]

VOLVE_FLAGS = [
    "flag_zero_pressure_onstream",
    "flag_zero_temp_onstream",
    "flag_negative_volume",
    "flag_onstream_gt_24",
    "is_invalid",
]

_SQL_FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|alter|create|truncate|msck|refresh|grant|revoke|load|cache|uncache|analyze|set|reset)\b",
    re.IGNORECASE,
)

PRESET_QUERIES: list[tuple[str, str, str]] = [
    (
        "Volve producer vs injector",
        "Row-level role totals from volve_daily. Volume columns are not added together. "
        "Units: Sm3 assumed, UNVERIFIED.",
        """
SELECT
  CASE
    WHEN is_producer THEN 'producer'
    WHEN is_injector THEN 'injector'
    ELSE 'other'
  END AS role,
  well_type,
  COUNT(*) AS row_count,
  SUM(CASE WHEN is_invalid THEN 1 ELSE 0 END) AS invalid_rows,
  SUM(bore_oil_vol) AS sum_bore_oil_vol,
  SUM(bore_gas_vol) AS sum_bore_gas_vol,
  SUM(bore_wat_vol) AS sum_bore_wat_vol,
  SUM(bore_wi_vol) AS sum_bore_wi_vol
FROM volve_daily
GROUP BY
  CASE
    WHEN is_producer THEN 'producer'
    WHEN is_injector THEN 'injector'
    ELSE 'other'
  END,
  well_type
ORDER BY role, well_type
""".strip(),
    ),
    (
        "Volve yearly volumes for valid producer rows",
        "is_invalid = false and is_producer = true. Oil, gas, and water stay in separate columns.",
        """
SELECT
  npd_well_bore_name,
  YEAR(dateprd) AS year,
  SUM(bore_oil_vol) AS sum_bore_oil_vol,
  SUM(bore_gas_vol) AS sum_bore_gas_vol,
  SUM(bore_wat_vol) AS sum_bore_wat_vol
FROM volve_daily
WHERE is_invalid = false AND is_producer = true
GROUP BY npd_well_bore_name, YEAR(dateprd)
ORDER BY year, npd_well_bore_name
""".strip(),
    ),
    (
        "Volve operational flags",
        "Invalid rows (negative volume or on-stream hours > 24) are separate from zero pressure/temperature flags.",
        """
SELECT
  SUM(CASE WHEN flag_negative_volume THEN 1 ELSE 0 END) AS flag_negative_volume,
  SUM(CASE WHEN flag_onstream_gt_24 THEN 1 ELSE 0 END) AS flag_onstream_gt_24,
  SUM(CASE WHEN is_invalid THEN 1 ELSE 0 END) AS is_invalid,
  SUM(CASE WHEN flag_zero_pressure_onstream THEN 1 ELSE 0 END) AS flag_zero_pressure_onstream,
  SUM(CASE WHEN flag_zero_temp_onstream THEN 1 ELSE 0 END) AS flag_zero_temp_onstream,
  COUNT(*) AS row_count
FROM volve_daily
""".strip(),
    ),
    (
        "GOGET fields by country, fuel, and status",
        "Field counts only. Oil million bbl/y and gas million m3/y are not added.",
        """
SELECT country_area, fuel_type, status, COUNT(*) AS field_count
FROM goget_gog_fields_map
GROUP BY country_area, fuel_type, status
ORDER BY field_count DESC
LIMIT 50
""".strip(),
    ),
    (
        "EIA international crude oil by unit",
        "One row per units value so different units are not mixed.",
        """
SELECT
  units,
  COUNT(*) AS row_count,
  COUNT(DISTINCT geography) AS geographies,
  COUNT(DISTINCT series_id) AS series_count,
  MIN(period_date) AS min_period,
  MAX(period_date) AS max_period
FROM eia_curated_crude_oil_production_intl
GROUP BY units
ORDER BY row_count DESC
""".strip(),
    ),
    (
        "EIA oil and gas prices by unit",
        "Counts only, split by source, units, and frequency.",
        """
SELECT source, units, frequency, COUNT(DISTINCT series_id) AS series_count, COUNT(*) AS row_count
FROM eia_curated_oil_gas_prices
GROUP BY source, units, frequency
ORDER BY source, units, frequency
""".strip(),
    ),
    (
        "Kaggle country-year sample (units UNVERIFIED)",
        "oil_prod32_14 and gas_prod55_14 are separate columns. Units UNVERIFIED. Not added.",
        """
SELECT year, cty_name, oil_prod32_14, gas_prod55_14
FROM kaggle_oil_gas_1932_2014
WHERE year >= 2000
ORDER BY cty_name, year
LIMIT 500
""".strip(),
    ),
]


def sql_view_name(table_path: str) -> str:
    """Turn a processed table path into a Spark SQL view name."""
    rel = table_path.replace("\\", "/")
    if rel.endswith(".parquet"):
        rel = rel[: -len(".parquet")]
    parts = [part for part in rel.split("/") if part]
    if "processed" in parts:
        parts = parts[parts.index("processed") + 1 :]
    return "_".join(parts)


def _path_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    if path.is_dir():
        return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())
    return 0


def resolve_table_path(table_path: str, cfg: dict[str, Any] | None = None) -> Path:
    active = cfg if cfg is not None else load_config()
    return Path(resolve_data_path(table_path, active))


def read_small_parquet(table_path: str, columns: list[str] | None = None) -> pd.DataFrame:
    """Read a processed/quarantine Parquet table with pandas when it is under 50 MB."""
    cfg = load_config()
    path = resolve_table_path(table_path, cfg)
    if not path.exists():
        raise FileNotFoundError(f"Parquet path does not exist: {path}")
    size = _path_bytes(path)
    if size >= PANDAS_MAX_BYTES:
        raise ValueError(
            f"{table_path} is {size:,} bytes, which is not under the 50 MB pandas limit."
        )
    return pd.read_parquet(path, columns=columns)


def preview_parquet(table_path: str, n: int = PREVIEW_ROWS) -> pd.DataFrame:
    """Read the first n rows without loading an entire large Parquet dataset."""
    cfg = load_config()
    path = resolve_table_path(table_path, cfg)
    if not path.exists():
        raise FileNotFoundError(f"Parquet path does not exist: {path}")
    table = ds.dataset(path.as_posix(), format="parquet").head(n)
    return table.to_pandas()


def load_catalogue(cfg: dict[str, Any] | None = None) -> tuple[list[dict[str, Any]], str]:
    """Load catalogue documents from MongoDB, or from the JSON fallback if MongoDB is offline."""
    active = cfg if cfg is not None else load_config()
    mongo_cfg = active.get("mongodb", {})
    uri = mongo_cfg.get("uri", "mongodb://localhost:27017")
    db_name = mongo_cfg.get("database", "oilgas_bda")
    coll_name = mongo_cfg.get("collection", "dataset_catalogue")
    source_note = "MongoDB not used"
    client: MongoClient | None = None
    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=1500)
        client.admin.command("ping")
        raw_docs = list(client[db_name][coll_name].find({}, {"_id": 0}))
        if raw_docs:
            return [_plain_doc(doc) for doc in raw_docs], f"MongoDB {db_name}.{coll_name}"
        source_note = f"MongoDB online but {db_name}.{coll_name} is empty"
    except PyMongoError as exc:
        source_note = f"MongoDB offline ({type(exc).__name__}: {exc})"
    finally:
        if client is not None:
            client.close()

    fallback = Path(get_path_builder(active)("reports_dir", "dataset_catalogue.json"))
    if not fallback.exists():
        raise FileNotFoundError(
            f"{source_note}. JSON fallback is missing: {fallback}. "
            "Run: python -m src.storage.mongo_catalogue"
        )
    docs = json.loads(fallback.read_text(encoding="utf-8"))
    return docs, f"{source_note}. Using {fallback.as_posix()}"


def _plain_doc(doc: dict[str, Any]) -> dict[str, Any]:
    plain: dict[str, Any] = {}
    for key, value in doc.items():
        if key == "_id":
            continue
        if hasattr(value, "isoformat"):
            plain[key] = value.isoformat()
        else:
            plain[key] = value
    return plain


def validate_select_sql(sql: str) -> str:
    """Accept a single read-only SELECT or WITH query."""
    text = sql.strip()
    text = re.sub(r"/\*.*?\*/", " ", text, flags=re.DOTALL)
    text = re.sub(r"--.*?$", " ", text, flags=re.MULTILINE).strip()
    if text.endswith(";"):
        text = text[:-1].strip()
    if not text:
        raise ValueError("SQL is empty.")
    if ";" in text:
        raise ValueError("Only one SQL statement is allowed.")
    if not re.match(r"(?is)^(select|with)\b", text):
        raise ValueError("Only SELECT or WITH queries are allowed.")
    if _SQL_FORBIDDEN.search(text):
        raise ValueError("Only read-only SELECT queries are allowed.")
    return text


def _sum_keeping_all_null(series: pd.Series) -> float:
    return series.sum(min_count=1)


def style_fig(fig: Any, title: str) -> Any:
    fig.update_layout(
        title=title,
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(12, 22, 38, 0.85)",
        font={"color": "#E6EDF4", "family": "sans-serif"},
        legend={"orientation": "h", "yanchor": "top", "y": -0.22},
        margin={"l": 48, "r": 24, "t": 56, "b": 48},
        hovermode="x unified",
    )
    fig.update_xaxes(gridcolor="#243246", zerolinecolor="#243246")
    fig.update_yaxes(gridcolor="#243246", zerolinecolor="#243246")
    return fig


def _inject_css() -> None:
    st.markdown(
        """
        <style>
        .block-container { padding-top: 1.1rem; padding-bottom: 2.5rem; max-width: 1280px; }
        div[data-testid="stMetric"] {
            background: #152033;
            border: 1px solid #2C3E50;
            border-left: 4px solid #E8A317;
            padding: 0.7rem 0.85rem;
            border-radius: 10px;
        }
        div[data-testid="stSidebar"] { background: #10192A; }
        .og-kicker { color: #E8A317; letter-spacing: 0.14em; font-size: 0.72rem; font-weight: 700; }
        .og-title { font-size: 1.55rem; font-weight: 720; margin: 0.1rem 0 0.15rem 0; }
        .og-sub { color: #9FB0C6; font-size: 0.92rem; margin-bottom: 0.4rem; }
        </style>
        """,
        unsafe_allow_html=True,
    )


def _header(title: str, subtitle: str) -> None:
    st.markdown(
        f"""
        <div class="og-kicker">OIL &amp; GAS DATA ANALYSIS</div>
        <div class="og-title">{title}</div>
        <div class="og-sub">{subtitle}</div>
        """,
        unsafe_allow_html=True,
    )


def _licence_caption() -> None:
    st.caption(
        "Licences: Volve — Equinor Open Data Licence (credit Equinor, no resale). "
        "GOGET — CC BY 4.0, Global Oil and Gas Extraction Tracker, Global Energy Monitor, "
        "March 2026 Release; this project modified the data. "
        "EIA — cite U.S. Energy Information Administration. "
        "Kaggle Oil and Gas 1932–2014 — source, author, and licence UNVERIFIED."
    )


@st.cache_data(ttl=30, show_spinner=False)
def cached_catalogue() -> tuple[list[dict[str, Any]], str]:
    return load_catalogue()


@st.cache_data(show_spinner=False)
def cached_read(table_path: str) -> pd.DataFrame:
    return read_small_parquet(table_path)


@st.cache_data(show_spinner=False)
def cached_preview(table_path: str) -> pd.DataFrame:
    return preview_parquet(table_path, PREVIEW_ROWS)


@st.cache_resource(show_spinner=False)
def cached_spark_views() -> Any:
    """Start Spark and register each processed table as a temp view."""
    cfg = load_config()
    spark = get_spark_session(cfg, app_name="oilgas-bda-dashboard")
    spark.sparkContext.setLogLevel("ERROR")
    docs, _source = load_catalogue(cfg)
    for doc in docs:
        view = sql_view_name(str(doc["table_id"]))
        path = str(doc.get("resolved_path") or resolve_data_path(str(doc["table_id"]), cfg))
        spark.read.parquet(path).createOrReplaceTempView(view)
    registered_views = {sql_view_name(str(doc["table_id"])) for doc in docs}
    for alias, source_view in QUERY_VIEW_ALIASES.items():
        if source_view in registered_views:
            spark.table(source_view).createOrReplaceTempView(alias)
    return spark


def page_catalogue() -> None:
    _header(
        "Dataset Catalogue & Explorer",
        "Schemas, null counts, licences, and a 100-row preview of each processed table.",
    )
    try:
        docs, source = cached_catalogue()
    except (OSError, ValueError, PyMongoError, json.JSONDecodeError) as exc:
        st.error(str(exc))
        return

    st.caption(f"Catalogue source: {source}")
    row_sum = sum(int(doc.get("row_count") or 0) for doc in docs)
    c1, c2, c3 = st.columns(3)
    c1.metric("Tables", f"{len(docs)}")
    c2.metric("Sum of table row counts", f"{row_sum:,}")
    c3.metric("Storage backend", str(docs[0].get("storage_backend", "local")) if docs else "—")
    st.caption(
        "The row-count sum adds every catalogue table. Curated EIA tables are subsets of the "
        "raw EIA tables, so this is not a count of unique records."
    )

    sources = sorted({str(doc.get("source", "")) for doc in docs})
    picked_sources = st.multiselect("Source", sources, default=sources)
    visible = [doc for doc in docs if str(doc.get("source", "")) in picked_sources]
    labels = [
        f"{doc.get('source')} · {doc['table_id']} · {int(doc.get('row_count') or 0):,} rows"
        for doc in visible
    ]
    if not labels:
        st.info("No tables match the source filter.")
        _licence_caption()
        return
    choice = st.selectbox("Table", labels, index=0)
    doc = visible[labels.index(choice)]

    columns = list(doc.get("columns") or [])
    null_cells = sum(int(col.get("null_count") or 0) for col in columns)
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Rows", f"{int(doc.get('row_count') or 0):,}")
    m2.metric("Columns", f"{int(doc.get('column_count') or len(columns)):,}")
    m3.metric("Null cells (sum of column null counts)", f"{null_cells:,}")
    on_disk = resolve_table_path(str(doc["table_id"]))
    m4.metric("On-disk bytes", f"{_path_bytes(on_disk):,}" if on_disk.exists() else "missing")

    st.markdown(f"**Licence:** {doc.get('licence', 'UNVERIFIED')}")
    st.markdown(f"**Citation:** {doc.get('citation', 'UNVERIFIED')}")
    st.caption(
        f"Raw file: {doc.get('raw_file', 'UNVERIFIED')} · "
        f"Spark view `{sql_view_name(str(doc['table_id']))}` · "
        f"Updated {doc.get('updated_at', 'UNVERIFIED')}"
    )
    notes = doc.get("notes") or []
    if notes:
        st.info(" ".join(str(note) for note in notes))
    flags = doc.get("flag_definitions") or {}
    if flags:
        with st.expander("Flag definitions"):
            st.dataframe(
                pd.DataFrame([{"flag": key, "definition": value} for key, value in flags.items()]),
                hide_index=True,
                width="stretch",
            )

    schema = pd.DataFrame(columns)
    preferred = ["name", "dtype", "unit", "null_count", "null_pct", "min", "max", "examples"]
    ordered = [col for col in preferred if col in schema.columns] + [
        col for col in schema.columns if col not in preferred
    ]
    st.subheader("Schema")
    st.dataframe(schema[ordered], hide_index=True, width="stretch")

    st.subheader(f"Preview ({PREVIEW_ROWS} rows)")
    try:
        preview = cached_preview(str(doc["table_id"]))
        st.caption(f"Preview rows returned: {len(preview):,}.")
        st.dataframe(preview, hide_index=True, width="stretch")
    except Exception as exc:
        st.error(f"Preview failed: {exc}")
    _licence_caption()


def page_volve() -> None:
    _header(
        "Volve Field Production & Operations",
        "Equinor Volve daily production. Credit Equinor. Volumes are not added across oil, gas, water, or injection.",
    )
    try:
        daily = cached_read("Data/processed/volve/daily.parquet").copy()
    except Exception as exc:
        st.error(str(exc))
        return

    daily["dateprd"] = pd.to_datetime(daily["dateprd"])
    daily["series"] = daily["npd_well_bore_name"].astype(str) + " (" + daily["well_type"].astype(str) + ")"

    names = sorted(daily["npd_well_bore_name"].dropna().unique().tolist())
    picked = st.multiselect("Wellbore", names, default=names)
    exclude_invalid = st.toggle("Exclude records where is_invalid == True", value=True)
    date_min = daily["dateprd"].min().date()
    date_max = daily["dateprd"].max().date()
    start, end = st.slider("Date range", min_value=date_min, max_value=date_max, value=(date_min, date_max))
    metric_labels = [label for _col, label, _unit in VOLVE_METRICS]
    chosen_metrics = st.multiselect("Series", metric_labels, default=metric_labels)

    view = daily[daily["npd_well_bore_name"].isin(picked)].copy()
    view = view[(view["dateprd"] >= pd.Timestamp(start)) & (view["dateprd"] <= pd.Timestamp(end))]
    invalid_in_window = int(view["is_invalid"].fillna(False).sum()) if len(view) else 0
    if exclude_invalid:
        view = view[view["is_invalid"] == False]  # noqa: E712

    c1, c2, c3 = st.columns(3)
    c1.metric("Rows in view", f"{len(view):,}")
    c2.metric("Wellbores in view", f"{view['npd_well_bore_name'].nunique() if len(view) else 0}")
    c3.metric(
        "Invalid rows hidden" if exclude_invalid else "Invalid rows in view",
        f"{invalid_in_window:,}",
    )
    st.caption(
        "is_invalid is true when flag_negative_volume or flag_onstream_gt_24 is true. "
        "Those rows stay in the Parquet table. This toggle only changes the chart and summary. "
        "Oil, gas, and water units: Sm3 (assumed same as monthly, UNVERIFIED). "
        "Pressure: UNVERIFIED (bar assumed). Temperature: UNVERIFIED (degC assumed)."
    )

    if view.empty:
        st.info("No rows match the current filters.")
        _licence_caption()
        return

    for column, label, unit in VOLVE_METRICS:
        if label not in chosen_metrics:
            continue
        plot_df = view[["series", "dateprd", column]].copy()
        duplicate_rows = int(plot_df.duplicated(["series", "dateprd"]).sum())
        if duplicate_rows:
            plot_df = plot_df.groupby(["series", "dateprd"], as_index=False)[column].mean()
        fig = px.line(plot_df, x="dateprd", y=column, color="series", markers=False)
        style_fig(fig, f"{label} ({unit})")
        fig.update_yaxes(title=unit)
        fig.update_xaxes(title="dateprd")
        st.plotly_chart(fig, width="stretch")
        if duplicate_rows:
            st.caption(
                f"{duplicate_rows:,} duplicate series-date rows were averaged for the {label} chart only. "
                "The summary table below still uses the unaggregated rows."
            )

    work = view.copy()
    work["role"] = "other"
    work.loc[work["is_producer"] == True, "role"] = "producer"  # noqa: E712
    work.loc[work["is_injector"] == True, "role"] = "injector"  # noqa: E712
    role_summary = (
        work.groupby("role", dropna=False)
        .agg(
            rows=("dateprd", "size"),
            wells=("npd_well_bore_name", "nunique"),
            oil_vol_sum=("bore_oil_vol", _sum_keeping_all_null),
            gas_vol_sum=("bore_gas_vol", _sum_keeping_all_null),
            water_vol_sum=("bore_wat_vol", _sum_keeping_all_null),
            wi_vol_sum=("bore_wi_vol", _sum_keeping_all_null),
            invalid_rows=("is_invalid", "sum"),
        )
        .reset_index()
    )
    st.subheader("Producer vs injector")
    st.caption(
        "Sums skip missing values. An all-missing volume stays blank rather than becoming zero. "
        "Oil, gas, water, and injection water are not added together."
    )
    st.dataframe(role_summary, hide_index=True, width="stretch")

    by_well = (
        work.groupby(["npd_well_bore_name", "well_type", "role"], dropna=False)
        .agg(
            rows=("dateprd", "size"),
            oil_vol_sum=("bore_oil_vol", _sum_keeping_all_null),
            gas_vol_sum=("bore_gas_vol", _sum_keeping_all_null),
            water_vol_sum=("bore_wat_vol", _sum_keeping_all_null),
            wi_vol_sum=("bore_wi_vol", _sum_keeping_all_null),
            invalid_rows=("is_invalid", "sum"),
        )
        .reset_index()
        .sort_values(["role", "npd_well_bore_name", "well_type"])
    )
    st.subheader("Wellbore breakdown")
    st.dataframe(by_well, hide_index=True, width="stretch")
    _licence_caption()


def page_map() -> None:
    _header(
        "Global Fields Map",
        "GOGET field locations. CC BY 4.0, Global Energy Monitor, March 2026. Data was modified.",
    )
    try:
        fields = cached_read("Data/processed/goget/gog_fields_map.parquet").copy()
    except Exception as exc:
        st.error(str(exc))
        return

    fields["status_display"] = fields["status"].fillna("(missing)")
    fuels = sorted(fields["fuel_type"].dropna().unique().tolist())
    statuses = sorted(fields["status_display"].unique().tolist())
    picked_fuels = st.multiselect("Fuel type", fuels, default=fuels)
    picked_status = st.multiselect("Status", statuses, default=statuses)
    filtered = fields[
        fields["fuel_type"].isin(picked_fuels) & fields["status_display"].isin(picked_status)
    ].copy()
    map_df = filtered[(filtered["has_valid_coords"] == True)].dropna(subset=["latitude", "longitude"])  # noqa: E712
    omitted = len(filtered) - len(map_df)

    c1, c2, c3 = st.columns(3)
    c1.metric("Fields after filters", f"{len(filtered):,}")
    c2.metric("Plotted (valid coordinates)", f"{len(map_df):,}")
    c3.metric("Omitted from map", f"{omitted:,}")
    st.caption(
        "The map uses latitude and longitude only where has_valid_coords is true. "
        "Oil (million bbl/y) and gas (million m3/y) are shown as separate hover fields and are not added. "
        "The bar chart counts fields. It does not sum production."
    )

    if map_df.empty:
        st.info("No fields with valid coordinates match the filters.")
    else:
        fig = px.scatter_geo(
            map_df,
            lat="latitude",
            lon="longitude",
            color="fuel_type",
            hover_name="unit_name",
            hover_data={
                "country_area": True,
                "status_display": True,
                "onshore_offshore": True,
                "oil_million_bbl_per_y": ":.3f",
                "oil_data_year": True,
                "gas_million_m3_per_y": ":.3f",
                "gas_data_year": True,
                "latitude": False,
                "longitude": False,
            },
            projection="natural earth",
            color_discrete_map=FUEL_COLORS,
        )
        fig.update_traces(marker={"size": 6, "opacity": 0.75})
        fig.update_layout(
            template="plotly_dark",
            paper_bgcolor="rgba(0,0,0,0)",
            font={"color": "#E6EDF4"},
            margin={"l": 0, "r": 0, "t": 24, "b": 0},
            legend_title_text="fuel_type",
            height=560,
        )
        fig.update_geos(
            showcountries=True,
            showcoastlines=True,
            showland=True,
            landcolor="#1B2838",
            oceancolor="#0B1220",
            countrycolor="#3D5168",
            coastlinecolor="#3D5168",
            bgcolor="rgba(0,0,0,0)",
            fitbounds="locations",
        )
        st.plotly_chart(fig, width="stretch")

    if filtered.empty:
        st.info("No countries to rank for the current filters.")
    else:
        ranked = (
            filtered.groupby("country_area", dropna=False)
            .size()
            .reset_index(name="field_count")
            .sort_values("field_count", ascending=False)
        )
        top_n = min(15, len(ranked))
        top = ranked.head(top_n).sort_values("field_count", ascending=True)
        bar = px.bar(
            top,
            x="field_count",
            y="country_area",
            orientation="h",
            text="field_count",
            color_discrete_sequence=["#E8A317"],
        )
        style_fig(bar, f"Top {top_n} countries by field count")
        bar.update_layout(showlegend=False, yaxis_title="", xaxis_title="field count")
        st.plotly_chart(bar, width="stretch")
    _licence_caption()


def _series_line_chart(frame: pd.DataFrame, title: str, y_title: str) -> None:
    if frame.empty:
        st.info("No rows for this unit and frequency.")
        return
    latest = (
        frame.dropna(subset=["value"])
        .sort_values("period_date")
        .groupby("series_id", as_index=False)
        .tail(1)
        .sort_values("value", ascending=False)
    )
    options = frame[["series_id", "name"]].drop_duplicates().sort_values(["name", "series_id"])
    name_counts = options["name"].value_counts()
    id_by_label: dict[str, str] = {}
    label_by_id: dict[str, str] = {}
    for series_id, series_name in options.itertuples(index=False, name=None):
        label = str(series_name)
        if int(name_counts.get(series_name, 0)) > 1:
            label = f"{series_name} [{series_id}]"
        id_by_label[label] = str(series_id)
        label_by_id[str(series_id)] = label
    labels = list(id_by_label.keys())
    default_ids = [sid for sid in latest["series_id"].head(6).tolist() if str(sid) in label_by_id]
    default_labels = [label_by_id[str(sid)] for sid in default_ids]
    picked = st.multiselect("Series", labels, default=default_labels, key=f"series-{title}")
    if not picked:
        st.info("Select at least one series. Series are not summed.")
        return
    chosen_ids = [id_by_label[label] for label in picked if label in id_by_label]
    plot_df = frame[frame["series_id"].isin(chosen_ids)].sort_values("period_date")
    fig = px.line(plot_df, x="period_date", y="value", color="name")
    style_fig(fig, title)
    fig.update_yaxes(title=y_title)
    fig.update_xaxes(title="period_date")
    st.plotly_chart(fig, width="stretch")
    st.caption("Each line is one series_id. Values from different series are not added.")


def _unit_breakdown(frame: pd.DataFrame) -> pd.DataFrame:
    return (
        frame.groupby(["units", "frequency"], dropna=False)
        .agg(rows=("value", "size"), series_count=("series_id", "nunique"))
        .reset_index()
        .sort_values(["units", "frequency"])
    )


def page_markets() -> None:
    _header(
        "Country & Market Trends",
        "EIA series stay inside a single unit. Kaggle production units are UNVERIFIED.",
    )
    intl_tab, price_tab, kaggle_tab = st.tabs(
        [
            "EIA international crude oil",
            "EIA oil & gas prices",
            "Kaggle 1932–2014",
        ]
    )
    with intl_tab:
        st.caption("Source: Data/processed/eia_curated/crude_oil_production_intl.parquet. Cite U.S. EIA.")
        try:
            intl = cached_read("Data/processed/eia_curated/crude_oil_production_intl.parquet").copy()
        except Exception as exc:
            st.error(str(exc))
            intl = None
        if intl is not None:
            intl["period_date"] = pd.to_datetime(intl["period_date"])
            breakdown = _unit_breakdown(intl)
            st.dataframe(breakdown, hide_index=True, width="stretch")
            st.caption("Charts below are split by the units column. Different units are not drawn on one axis.")
            for unit, unit_df in intl.groupby("units", dropna=False):
                st.markdown(f"**Unit:** {unit}")
                frequencies = sorted(unit_df["frequency"].dropna().unique().tolist())
                frequency = frequencies[0] if len(frequencies) == 1 else st.selectbox(
                    "Frequency", frequencies, key=f"intl-freq-{unit}"
                )
                _series_line_chart(
                    unit_df[unit_df["frequency"] == frequency],
                    f"International crude oil ({unit}, frequency {frequency})",
                    str(unit),
                )
    with price_tab:
        st.caption("Source: Data/processed/eia_curated/oil_gas_prices.parquet. Cite U.S. EIA.")
        try:
            prices = cached_read("Data/processed/eia_curated/oil_gas_prices.parquet").copy()
        except Exception as exc:
            st.error(str(exc))
            prices = None
        if prices is not None:
            prices["period_date"] = pd.to_datetime(prices["period_date"])
            price_units = (
                prices.groupby(["source", "units", "frequency"], dropna=False)
                .agg(rows=("value", "size"), series_count=("series_id", "nunique"))
                .reset_index()
                .sort_values(["source", "units", "frequency"])
            )
            st.dataframe(price_units, hide_index=True, width="stretch")
            source_unit = (
                prices.groupby(["source", "units"], dropna=False)
                .size()
                .reset_index(name="rows")
                .sort_values(["source", "units"])
            )
            unit_tabs = st.tabs(
                [f"{row.source} · {row.units}" for row in source_unit.itertuples(index=False)]
            )
            for tab, row in zip(unit_tabs, source_unit.itertuples(index=False), strict=False):
                with tab:
                    part = prices[(prices["source"] == row.source) & (prices["units"] == row.units)]
                    frequencies = sorted(part["frequency"].dropna().unique().tolist())
                    default_freq = "M" if "M" in frequencies else frequencies[0]
                    frequency = st.selectbox(
                        "Frequency",
                        frequencies,
                        index=frequencies.index(default_freq),
                        key=f"price-freq-{row.source}-{row.units}",
                    )
                    st.caption("Annual and monthly series are not plotted together.")
                    _series_line_chart(
                        part[part["frequency"] == frequency],
                        f"{row.source} prices ({row.units}, frequency {frequency})",
                        str(row.units),
                    )
    with kaggle_tab:
        st.warning(
            "Units UNVERIFIED. oil_prod32_14 and gas_prod55_14 are plotted separately and are not added. "
            "Kaggle source page, author, and licence are UNVERIFIED."
        )
        try:
            kaggle = cached_read("Data/processed/kaggle/oil_gas_1932_2014.parquet").copy()
        except Exception as exc:
            st.error(str(exc))
            kaggle = None
        if kaggle is not None:
            coverage = (
                kaggle.groupby("cty_name")["oil_prod32_14"]
                .apply(lambda s: int(s.notna().sum()))
                .sort_values(ascending=False)
            )
            countries = sorted(kaggle["cty_name"].dropna().unique().tolist())
            default_country = coverage.index[0] if len(coverage) else None
            picked = st.multiselect(
                "Country",
                countries,
                default=[default_country] if default_country in countries else [],
            )
            st.caption(
                "The default country is the one with the most non-null oil_prod32_14 rows in this file. "
                "That is a coverage count, not a ranked production total."
            )
            part = kaggle[kaggle["cty_name"].isin(picked)].sort_values("year")
            if part.empty:
                st.info("Select at least one country.")
            else:
                oil = px.line(part, x="year", y="oil_prod32_14", color="cty_name")
                style_fig(oil, "oil_prod32_14 (Units UNVERIFIED)")
                oil.update_yaxes(title="oil_prod32_14 (UNVERIFIED)")
                st.plotly_chart(oil, width="stretch")
                gas = px.line(part, x="year", y="gas_prod55_14", color="cty_name")
                style_fig(gas, "gas_prod55_14 (Units UNVERIFIED)")
                gas.update_yaxes(title="gas_prod55_14 (UNVERIFIED)")
                st.plotly_chart(gas, width="stretch")
    _licence_caption()


def _flag_bar(frame: pd.DataFrame, columns: list[str], title: str) -> None:
    present = [col for col in columns if col in frame.columns]
    if not present:
        st.info("None of the expected flag columns are in this table.")
        return
    counts = pd.DataFrame({"flag": present, "true_count": [int(frame[col].sum()) for col in present]})
    fig = px.bar(counts, x="flag", y="true_count", color_discrete_sequence=["#E85D04"])
    style_fig(fig, title)
    fig.update_layout(showlegend=False, xaxis_title="", yaxis_title="rows where flag is true")
    st.plotly_chart(fig, width="stretch")
    st.dataframe(counts, hide_index=True, width="stretch")


def page_anomalies() -> None:
    _header(
        "Anomaly Detection & Quarantine",
        "Invalid records stay in quarantine. Missing values and genuine extremes are not deleted.",
    )
    cfg = load_config()
    flags_path = resolve_table_path("Data/analytics/anomaly_flags.parquet", cfg)
    summary_path = resolve_table_path("Data/analytics/anomaly_summary.parquet", cfg)
    if flags_path.exists() and summary_path.exists():
        st.success("Loaded Nidhishree analytics tables from Data/analytics/.")
        try:
            flags = read_small_parquet("Data/analytics/anomaly_flags.parquet")
            summary = read_small_parquet("Data/analytics/anomaly_summary.parquet")
        except Exception as exc:
            st.error(str(exc))
            return
        c1, c2 = st.columns(2)
        c1.metric("anomaly_flags rows", f"{len(flags):,}")
        c2.metric("anomaly_summary rows", f"{len(summary):,}")
        if "anomaly_type" in summary.columns and "event_count" in summary.columns:
            grouped = summary.groupby("anomaly_type", dropna=False)["event_count"].sum().reset_index()
            fig = px.bar(grouped, x="anomaly_type", y="event_count", color_discrete_sequence=["#E8A317"])
            style_fig(fig, "Event count by anomaly_type")
            st.plotly_chart(fig, width="stretch")
        st.subheader("anomaly_summary")
        st.dataframe(summary, hide_index=True, width="stretch")
        st.subheader("anomaly_flags")
        st.dataframe(flags.head(200), hide_index=True, width="stretch")
        if len(flags) > 200:
            st.caption("Showing the first 200 anomaly_flags rows.")
        _licence_caption()
        return

    st.info(
        "Data/analytics/anomaly_flags.parquet and anomaly_summary.parquet are not both present. "
        "Showing Volve operational flags and Data/quarantine/volve_invalid.parquet instead."
    )
    st.caption(
        "Invalid means physically impossible: negative oil/gas/water volume, or on-stream hours above 24. "
        "Those rows are copied to quarantine and kept in the daily table. "
        "Zero pressure or temperature while on stream is an operational flag, not an invalid record. "
        "Missing measurements stay null. Extreme values are not removed."
    )
    try:
        daily = cached_read("Data/processed/volve/daily.parquet")
    except Exception as exc:
        st.error(str(exc))
        daily = None
    if daily is not None:
        st.subheader("Volve daily flags")
        _flag_bar(daily, VOLVE_FLAGS, "Volve daily flag counts")
        flagged = daily[daily[VOLVE_FLAGS].any(axis=1)]
        st.caption(f"Rows with at least one listed flag: {len(flagged):,} of {len(daily):,}.")
        st.dataframe(flagged.head(100), hide_index=True, width="stretch")

    try:
        quarantine = cached_read("Data/quarantine/volve_invalid.parquet")
    except Exception as exc:
        st.error(str(exc))
        quarantine = None
    if quarantine is not None:
        st.subheader("Quarantine: volve_invalid.parquet")
        st.metric("Quarantine rows", f"{len(quarantine):,}")
        _flag_bar(quarantine, VOLVE_FLAGS, "Flags inside the quarantine table")
        st.dataframe(quarantine, hide_index=True, width="stretch")
    _licence_caption()


def page_sql() -> None:
    _header(
        "Live Spark SQL Query Runner",
        "Read-only Spark SQL against temp views of Data/processed Parquet.",
    )
    try:
        docs, source = cached_catalogue()
    except Exception as exc:
        st.error(str(exc))
        return

    translate_and_run = False
    with st.expander(
        "Natural Language to Query Translator (Spark SQL • MongoDB • Cassandra CQL)"
    ):
        prompt = st.text_input(
            "Describe the query",
            placeholder="most production in Iraq",
            key="nl_query_prompt",
        )
        if st.button("Translate & Run", key="nl_translate_run", type="primary"):
            st.session_state.pop("nl_translation", None)
            try:
                translated = translate_natural_language(prompt)
            except ValueError as exc:
                st.error(str(exc))
            else:
                st.session_state["sql_text"] = translated["spark_sql"]
                st.session_state["nl_translation"] = translated
                translate_and_run = True

        translated = st.session_state.get("nl_translation")
        if translated:
            st.caption(translated["intent_summary"])
            mongo_column, cql_column = st.columns(2)
            with mongo_column:
                st.markdown("**MongoDB Query**")
                st.code(translated["mongodb_query"], language="javascript")
            with cql_column:
                st.markdown("**Cassandra CQL**")
                st.code(translated["cassandra_cql"], language="sql")
                st.caption(translated["cassandra_note"])
            st.caption(
                "MongoDB and Cassandra queries are illustrative equivalents for row-level "
                "collections/tables; this runner executes Spark SQL only."
            )

    views = pd.DataFrame(
        [
            {
                "view": sql_view_name(str(doc["table_id"])),
                "table_id": doc["table_id"],
                "rows": doc.get("row_count"),
            }
            for doc in docs
        ]
    )
    with st.expander("Temp views registered when a query runs"):
        st.caption(source)
        st.dataframe(views, hide_index=True, width="stretch")

    preset_labels = [item[0] for item in PRESET_QUERIES]
    preset = st.selectbox("Preset query", preset_labels)
    _name, description, preset_sql = PRESET_QUERIES[preset_labels.index(preset)]
    st.caption(description)
    if "sql_text" not in st.session_state:
        st.session_state.sql_text = preset_sql

    def _load_preset(sql: str) -> None:
        st.session_state.sql_text = sql

    st.button("Load preset into editor", on_click=_load_preset, args=(preset_sql,))
    sql_text = st.text_area("Spark SQL", height=220, key="sql_text")
    run = st.button("Run query", type="primary")
    if not run and not translate_and_run:
        _licence_caption()
        return
    try:
        statement = validate_select_sql(sql_text)
    except ValueError as exc:
        st.error(str(exc))
        _licence_caption()
        return
    st.code(statement, language="sql")
    try:
        with st.spinner("Starting Spark (first query loads the JVM) and running SQL..."):
            spark = cached_spark_views()
            started = time.perf_counter()
            result = spark.sql(statement).limit(SQL_DISPLAY_ROWS + 1).toPandas()
            elapsed = time.perf_counter() - started
    except Exception as exc:
        st.error(f"{type(exc).__name__}: {exc}")
        _licence_caption()
        return
    truncated = len(result) > SQL_DISPLAY_ROWS
    shown = result.head(SQL_DISPLAY_ROWS)
    st.caption(
        f"Returned {len(shown):,} displayed rows in {elapsed:.2f} seconds"
        + (f". Output truncated to {SQL_DISPLAY_ROWS:,} rows." if truncated else ".")
    )
    st.dataframe(shown, hide_index=True, width="stretch")
    st.download_button(
        "Download CSV",
        data=shown.to_csv(index=False).encode("utf-8"),
        file_name="query_result.csv",
        mime="text/csv",
    )
    _licence_caption()


def main() -> None:
    st.set_page_config(
        page_title="Oil & Gas Data Analysis",
        page_icon="🛢",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    _inject_css()
    st.sidebar.markdown("### Oil & Gas")
    st.sidebar.caption("Local Parquet · Spark SQL · Plotly")
    if "nav_page" not in st.session_state:
        requested = st.query_params.get("page", PAGES[0])
        st.session_state.nav_page = requested if requested in PAGES else PAGES[0]
    page = st.sidebar.radio("Page", PAGES, key="nav_page")
    if st.query_params.get("page") != page:
        st.query_params["page"] = page
    st.sidebar.markdown("---")
    st.sidebar.caption(
        "Paths come from config/config.yaml. "
        "Raw files are not modified. "
        "Quantities with different units are never added."
    )

    if page == PAGES[0]:
        page_catalogue()
    elif page == PAGES[1]:
        page_volve()
    elif page == PAGES[2]:
        page_map()
    elif page == PAGES[3]:
        page_markets()
    elif page == PAGES[4]:
        page_anomalies()
    else:
        page_sql()


if __name__ == "__main__":
    main()
