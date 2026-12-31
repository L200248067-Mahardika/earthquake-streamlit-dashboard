from __future__ import annotations
from sqlalchemy import text
def query_df(sql, params=None):
    engine = get_engine()

    with engine.connect() as connection:
        return pd.read_sql_query(
            text(sql),
            connection,
            params=params or {}
        )
from datetime import date, timedelta
import math

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from db import (
    get_engine,
    get_filter_options,
    get_time_bounds,
)

st.set_page_config(
    page_title="Seismic Intelligence | Operations",
    page_icon="◈",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ----------------------------- Design system ------------------------------
ORANGE = "#F07832"
BG = "#0B0D10"
PANEL = "#15181D"
PANEL_2 = "#1C2026"
BORDER = "#2B3038"
TEXT = "#F3F4F6"
MUTED = "#9CA3AF"
GRID = "#2B3038"

st.markdown(
    f"""
    <style>
      @import url('https://fonts.googleapis.com/css2?family=DM+Mono:wght@400;500&family=Inter:wght@400;500;600;700;800&display=swap');
      html, body, [class*="css"] {{
        font-family: 'Inter', sans-serif;
      }}
      .stApp {{ background: {BG}; color: {TEXT}; }}
      [data-testid="stHeader"] {{ background: rgba(11,13,16,.88); }}
      [data-testid="stSidebar"] {{
        background: #101317;
        border-right: 1px solid {BORDER};
      }}
      [data-testid="stMetric"] {{
        background: {PANEL};
        border: 1px solid {BORDER};
        padding: 16px 18px;
        border-radius: 10px;
      }}
      [data-testid="stMetricLabel"] p {{
        color: {MUTED} !important;
        font-size: .72rem !important;
        text-transform: uppercase;
        letter-spacing: .09em;
        font-weight: 700;
      }}
      [data-testid="stMetricValue"] {{
        color: {TEXT};
        font-family: 'DM Mono', monospace;
      }}
      h1, h2, h3 {{ letter-spacing: -.035em; }}
      h1 {{ font-weight: 800 !important; }}
      h2 {{ font-size: 1.18rem !important; font-weight: 700 !important; }}
      h3 {{ font-size: 1rem !important; }}
      div[data-testid="stVerticalBlockBorderWrapper"] {{
        border-color: {BORDER};
        border-radius: 10px;
      }}
      .eyebrow {{
        color: {ORANGE}; font-family: 'DM Mono', monospace;
        text-transform: uppercase; letter-spacing: .16em;
        font-size: .68rem; font-weight: 500;
      }}
      .muted {{ color: {MUTED}; }}
      .status-dot {{
        display:inline-block; width:7px; height:7px; border-radius:50%;
        background:{ORANGE}; margin-right:7px; vertical-align:middle;
      }}
      .section-rule {{ border-top:1px solid {BORDER}; margin: 1rem 0 1.2rem; }}
      .stButton button {{
        border: 1px solid {BORDER}; background: {PANEL_2};
        color: {TEXT}; border-radius: 7px; font-weight: 600;
      }}
      .stButton button:hover {{
        border-color: {ORANGE}; color: {ORANGE};
      }}
      [data-testid="stDataFrame"] {{ border: 1px solid {BORDER}; border-radius: 8px; }}
      .small-note {{ color:{MUTED}; font-size:.78rem; }}
      footer {{ visibility:hidden; }}
    </style>
    """,
    unsafe_allow_html=True,
)

PLOT_LAYOUT = dict(
    template="plotly_dark",
    paper_bgcolor=PANEL,
    plot_bgcolor=PANEL,
    font=dict(family="Inter, sans-serif", color=TEXT, size=11),
    margin=dict(l=12, r=12, t=28, b=12),
    xaxis=dict(gridcolor=GRID, zerolinecolor=GRID, title=None),
    yaxis=dict(gridcolor=GRID, zerolinecolor=GRID, title=None),
    legend=dict(bgcolor="rgba(0,0,0,0)", font=dict(color=MUTED)),
    colorway=[ORANGE, "#D1D5DB", "#777F8A", "#A7ADB5", "#525A65"],
)

# ------------------------------ Data helpers ------------------------------
@st.cache_data(ttl=120, show_spinner=False)
def cached_options():
    return get_filter_options()

@st.cache_data(ttl=120, show_spinner=False)
def cached_bounds():
    return get_time_bounds()

def build_filter_clause(filters: dict) -> tuple[str, dict]:
    clauses = ["1=1"]
    params = {}

    start_date = filters.get("start_date")
    end_date = filters.get("end_date")
    if start_date:
        clauses.append("event_time >= :start_ts")
        params["start_ts"] = pd.Timestamp(start_date).tz_localize("UTC").to_pydatetime()
    if end_date:
        clauses.append("event_time < :end_ts")
        params["end_ts"] = (pd.Timestamp(end_date) + pd.Timedelta(days=1)).tz_localize("UTC").to_pydatetime()

    hour_min, hour_max = filters.get("hours", (0, 23))
    if hour_min > 0 or hour_max < 23:
        clauses.append("EXTRACT(HOUR FROM event_time AT TIME ZONE 'UTC') BETWEEN :hour_min AND :hour_max")
        params.update(hour_min=int(hour_min), hour_max=int(hour_max))

    for key, column in [
        ("countries", "country"),
        ("regions", "region"),
        ("magnitude_categories", "magnitude_category"),
        ("depth_categories", "depth_category"),
        ("alerts", "alert"),
        ("event_types", "event_type"),
    ]:
        values = filters.get(key) or []
        if values:
            bind_names = []
            for i, value in enumerate(values):
                name = f"{key}_{i}"
                bind_names.append(f":{name}")
                params[name] = value
            clauses.append(f"{column} IN ({', '.join(bind_names)})")

    mag_min, mag_max = filters.get("magnitude_range", (0.0, 10.0))
    clauses.append("magnitude BETWEEN :mag_min AND :mag_max")
    params.update(mag_min=float(mag_min), mag_max=float(mag_max))

    depth_min, depth_max = filters.get("depth_range", (0.0, 1000.0))
    clauses.append("(depth_km IS NULL OR depth_km BETWEEN :depth_min AND :depth_max)")
    params.update(depth_min=float(depth_min), depth_max=float(depth_max))

    tsunami = filters.get("tsunami", "All")
    if tsunami == "Yes":
        clauses.append("tsunami = 1")
    elif tsunami == "No":
        clauses.append("(tsunami = 0 OR tsunami IS NULL)")

    return " AND ".join(clauses), params

def filtered_query(sql_template: str, filters: dict, extra_params: dict | None = None):
    where_sql, params = build_filter_clause(filters)
    params.update(extra_params or {})
    sql = sql_template.replace("/*FILTERS*/", where_sql)
    return query_df(sql, params)

def fmt_num(value, digits=0):
    if value is None or pd.isna(value):
        return "—"
    return f"{value:,.{digits}f}"

# --------------------------------- Header ----------------------------------
top_left, top_right = st.columns([4, 1])
with top_left:
    st.markdown('<div class="eyebrow">Earthquake data engineering platform / operations console</div>', unsafe_allow_html=True)
    st.title("Seismic Intelligence")
    st.caption("Global event monitoring · USGS source · UTC-normalized data")
with top_right:
    st.markdown("<div style='text-align:right;padding-top:20px;color:#9CA3AF;font-family:DM Mono,monospace;font-size:.72rem'>SYSTEM / 01<br><span style='color:#F07832'>● DATA VIEW</span></div>", unsafe_allow_html=True)

try:
    engine = get_engine()
    with engine.connect() as conn:
        conn.exec_driver_sql("SELECT 1")
    options = cached_options()
    bounds = cached_bounds()
except Exception as exc:
    st.error("Database connection unavailable. Check the Streamlit database secrets and Supabase Session Pooler settings.")
    with st.expander("Technical details"):
        st.code(str(exc))
    st.stop()

if not bounds or not bounds.get("min_date"):
    st.warning("The clean-event table is connected, but it contains no timestamped records yet.")
    st.info("Once the PySpark pipeline loads records into `public.earthquakes_clean`, this dashboard will populate automatically.")
    st.stop()

# --------------------------------- Sidebar ---------------------------------
with st.sidebar:
    st.markdown('<div class="eyebrow">Control panel</div>', unsafe_allow_html=True)
    st.header("Filters")
    if st.button("↻  Refresh dashboard", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    min_date = bounds["min_date"]
    max_date = bounds["max_date"]

    # Allow calendar selection through today, even if no earthquake records
    # exist on the selected date. Keep any future-dated database records selectable.
    calendar_max_date = max(max_date, date.today())

    st.markdown("**UTC date range**")
    start_date = st.date_input(
        "Start date",
        value=min_date,
        min_value=min_date,
        max_value=calendar_max_date,
        key="filter_start_date",
        help="Choose the first date to include (UTC).",
    )
    end_date = st.date_input(
        "End date",
        value=max_date,
        min_value=min_date,
        max_value=calendar_max_date,
        key="filter_end_date",
        help="Choose the last date to include (UTC). This date is inclusive.",
    )

    if start_date > end_date:
        st.warning("Start date is later than end date. The selected dates have been swapped.")
        start_date, end_date = end_date, start_date

    hours = st.slider("UTC hour range", 0, 23, (0, 23))

    countries_all = options.get("countries", [])
    countries = st.multiselect("Country", countries_all, placeholder="All countries")
    regions_all = options.get("regions", [])
    regions = st.multiselect("Region", regions_all, placeholder="All regions")

    mag_bounds = options.get("magnitude_bounds") or (0.0, 10.0)
    mag_low = float(mag_bounds[0] if mag_bounds[0] is not None else 0.0)
    mag_high = float(mag_bounds[1] if mag_bounds[1] is not None else 10.0)
    if mag_low == mag_high:
        mag_high = mag_low + 0.1
    magnitude_range = st.slider(
        "Magnitude range", min_value=mag_low, max_value=mag_high,
        value=(mag_low, mag_high), step=0.1,
    )
    magnitude_categories = st.multiselect(
        "Magnitude class", options.get("magnitude_categories", []),
        placeholder="All magnitude classes",
    )

    depth_bounds = options.get("depth_bounds") or (0.0, 1000.0)
    depth_low = max(0.0, float(depth_bounds[0] if depth_bounds[0] is not None else 0.0))
    depth_high = max(depth_low + 1.0, float(depth_bounds[1] if depth_bounds[1] is not None else 1000.0))
    depth_range = st.slider(
        "Depth range (km)", min_value=depth_low, max_value=depth_high,
        value=(depth_low, depth_high), step=max(0.1, round((depth_high-depth_low)/100, 1)),
    )
    depth_categories = st.multiselect(
        "Depth class", options.get("depth_categories", []),
        placeholder="All depth classes",
    )
    tsunami = st.radio("Tsunami flag", ["All", "Yes", "No"], horizontal=True)
    alerts = st.multiselect("Alert level", options.get("alerts", []), placeholder="All alert levels")
    event_types = st.multiselect("Event type", options.get("event_types", []), placeholder="All event types")
    st.markdown("---")
    st.caption("All time filters and derived time dimensions use UTC.")

filters = {
    "start_date": start_date,
    "end_date": end_date,
    "hours": hours,
    "countries": countries,
    "regions": regions,
    "magnitude_range": magnitude_range,
    "magnitude_categories": magnitude_categories,
    "depth_range": depth_range,
    "depth_categories": depth_categories,
    "tsunami": tsunami,
    "alerts": alerts,
    "event_types": event_types,
}
where_sql, where_params = build_filter_clause(filters)

# ---------------------------------- KPIs -----------------------------------
kpi_sql = """
SELECT COUNT(*) AS total_events,
       AVG(magnitude) AS avg_magnitude,
       MAX(magnitude) AS max_magnitude,
       COUNT(*) FILTER (WHERE tsunami = 1) AS tsunami_events,
       COUNT(*) FILTER (WHERE alert IS NOT NULL) AS alerted_events
FROM public.earthquakes_clean
WHERE /*FILTERS*/
"""
kpi = query_df(kpi_sql.replace("/*FILTERS*/", where_sql), where_params)
k = kpi.iloc[0] if not kpi.empty else {}

st.markdown('<div class="section-rule"></div>', unsafe_allow_html=True)
st.markdown('<div class="eyebrow">01 / Situation overview</div>', unsafe_allow_html=True)
m1, m2, m3, m4, m5 = st.columns(5)
m1.metric("Filtered events", fmt_num(k.get("total_events", 0)))
m2.metric("Average magnitude", fmt_num(k.get("avg_magnitude"), 2))
m3.metric("Maximum magnitude", fmt_num(k.get("max_magnitude"), 2))
m4.metric("Tsunami flagged", fmt_num(k.get("tsunami_events", 0)))
m5.metric("Alerted events", fmt_num(k.get("alerted_events", 0)))
st.caption("Metrics reflect the active filters, not the entire database.")

# ------------------------------- Analytics --------------------------------
st.markdown('<div class="section-rule"></div>', unsafe_allow_html=True)
st.markdown('<div class="eyebrow">02 / Event analytics</div>', unsafe_allow_html=True)

trend_sql = """
SELECT (event_time AT TIME ZONE 'UTC')::date AS utc_date,
       COUNT(*) AS total_events,
       AVG(magnitude) AS avg_magnitude,
       MAX(magnitude) AS max_magnitude
FROM public.earthquakes_clean
WHERE /*FILTERS*/
GROUP BY 1 ORDER BY 1
"""
mag_sql = """
SELECT magnitude_category, COUNT(*) AS total_events,
       AVG(magnitude) AS avg_magnitude
FROM public.earthquakes_clean
WHERE /*FILTERS*/
GROUP BY magnitude_category
ORDER BY CASE magnitude_category
  WHEN 'Minor' THEN 1 WHEN 'Light' THEN 2
  WHEN 'Moderate' THEN 3 WHEN 'Strong' THEN 4 ELSE 5 END
"""
depth_sql = """
SELECT COALESCE(depth_category, 'Unknown') AS depth_category,
       COUNT(*) AS total_events, AVG(magnitude) AS avg_magnitude
FROM public.earthquakes_clean
WHERE /*FILTERS*/
GROUP BY 1
ORDER BY CASE COALESCE(depth_category, 'Unknown')
  WHEN 'Shallow' THEN 1 WHEN 'Intermediate' THEN 2
  WHEN 'Deep' THEN 3 ELSE 4 END
"""
geo_sql = """
SELECT COALESCE(country, 'Unresolved') AS country,
       COALESCE(region, 'Unresolved') AS region,
       COUNT(*) AS total_events, AVG(magnitude) AS avg_magnitude,
       MAX(magnitude) AS max_magnitude
FROM public.earthquakes_clean
WHERE /*FILTERS*/
GROUP BY 1,2 ORDER BY total_events DESC LIMIT 12
"""

trend = filtered_query(trend_sql, filters)
mag_df = filtered_query(mag_sql, filters)
depth_df = filtered_query(depth_sql, filters)
geo_df = filtered_query(geo_sql, filters)

left, right = st.columns([1.55, 1])
with left:
    st.subheader("Event activity over time")
    if trend.empty:
        st.info("No events match the current filters.")
    else:
        fig = px.area(trend, x="utc_date", y="total_events", markers=True)
        fig.update_traces(line_color=ORANGE, fillcolor="rgba(240,120,50,.13)", marker=dict(size=5))
        fig.update_layout(**PLOT_LAYOUT, height=320, yaxis_title="Events", xaxis_title="UTC date")
        st.plotly_chart(fig, use_container_width=True)
with right:
    st.subheader("Magnitude classification")
    if mag_df.empty:
        st.info("No magnitude data for this selection.")
    else:
        fig = px.bar(mag_df, x="magnitude_category", y="total_events", text="total_events")
        fig.update_traces(marker_color=ORANGE, textposition="outside")
        fig.update_layout(**PLOT_LAYOUT, height=320, xaxis_title=None, yaxis_title="Events")
        st.plotly_chart(fig, use_container_width=True)

left, right = st.columns([1, 1.55])
with left:
    st.subheader("Depth profile")
    if depth_df.empty:
        st.info("No depth data for this selection.")
    else:
        fig = px.bar(depth_df, x="depth_category", y="total_events", text="total_events")
        fig.update_traces(marker_color="#AEB4BC", textposition="outside")
        fig.update_layout(**PLOT_LAYOUT, height=300, xaxis_title=None, yaxis_title="Events")
        st.plotly_chart(fig, use_container_width=True)
with right:
    st.subheader("Most active regions")
    if geo_df.empty:
        st.info("No geographic records for this selection.")
    else:
        geo_df["location"] = geo_df["region"] + ", " + geo_df["country"]
        fig = px.bar(geo_df.sort_values("total_events"), x="total_events", y="location", orientation="h", text="total_events")
        fig.update_traces(marker_color=ORANGE, textposition="outside")
        fig.update_layout(**PLOT_LAYOUT, height=300, xaxis_title="Events", yaxis_title=None, showlegend=False)
        st.plotly_chart(fig, use_container_width=True)

# -------------------------------- Map --------------------------------------
st.markdown('<div class="section-rule"></div>', unsafe_allow_html=True)
st.markdown('<div class="eyebrow">03 / Geographic intelligence</div>', unsafe_allow_html=True)
st.subheader("Global epicenter map")
map_sql = """
SELECT id, place, latitude, longitude, magnitude, depth_km, event_time, tsunami, alert
FROM public.earthquakes_clean
WHERE /*FILTERS*/
  AND latitude BETWEEN -90 AND 90
  AND longitude BETWEEN -180 AND 180
ORDER BY event_time DESC
LIMIT 3000
"""
map_df = filtered_query(map_sql, filters)
if map_df.empty:
    st.info("No mappable events match the active filters.")
else:
    fig = px.scatter_map(
        map_df,
        lat="latitude",
        lon="longitude",
        color="magnitude",
        size="magnitude",
        size_max=13,
        hover_name="place",
        hover_data={"event_time": True, "depth_km": True, "alert": True, "tsunami": True, "latitude": False, "longitude": False},
        color_continuous_scale=["#737B86", "#D1D5DB", ORANGE],
        zoom=0,
        height=470,
        map_style="carto-darkmatter",
    )
    fig.update_layout(
        paper_bgcolor=PANEL, margin=dict(l=0, r=0, t=0, b=0),
        font=dict(color=TEXT), coloraxis_colorbar=dict(title="Magnitude"),
    )
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Map is capped at the latest 3,000 matching events for browser performance.")

# ---------------------------- Event explorer -------------------------------
st.markdown('<div class="section-rule"></div>', unsafe_allow_html=True)
st.markdown('<div class="eyebrow">04 / Record-level investigation</div>', unsafe_allow_html=True)
st.subheader("Earthquake event explorer")
page_size = st.selectbox("Rows per page", [25, 50, 100], index=0)
total_rows = int(query_scalar(
    f"SELECT COUNT(*) FROM public.earthquakes_clean WHERE {where_sql}",
    where_params,
) or 0)
pages = max(1, math.ceil(total_rows / page_size))
page = st.number_input("Page", min_value=1, max_value=pages, value=1, step=1)
offset = (int(page) - 1) * page_size
explorer_sql = """
SELECT id, event_time, magnitude, magnitude_type, place, country, region,
       depth_km, depth_category, alert, tsunami, significance, event_type
FROM public.earthquakes_clean
WHERE /*FILTERS*/
ORDER BY event_time DESC
LIMIT :page_size OFFSET :offset
"""
explorer_params = dict(where_params)
explorer_params.update(page_size=int(page_size), offset=int(offset))
events = query_df(explorer_sql.replace("/*FILTERS*/", where_sql), explorer_params)
st.caption(f"{total_rows:,} matching records · page {int(page)} of {pages:,}")
st.dataframe(events, use_container_width=True, hide_index=True, height=430)
if not events.empty:
    csv = events.to_csv(index=False).encode("utf-8")
    st.download_button("Download this page as CSV", csv, "earthquake_events_page.csv", "text/csv")

# ---------------------------- Pipeline health ------------------------------
st.markdown('<div class="section-rule"></div>', unsafe_allow_html=True)
st.markdown('<div class="eyebrow">05 / Pipeline observability</div>', unsafe_allow_html=True)
st.subheader("Recent pipeline executions")
audit_sql = """
SELECT run_id, window_start_utc, window_end_utc, raw_count, clean_count,
       rejected_count, execution_duration_sec, status, started_at,
       finished_at, error_message
FROM public.pipeline_audit
ORDER BY started_at DESC
LIMIT 20
"""
try:
    audit = query_df(audit_sql, {})
    if audit.empty:
        st.info("No pipeline audit records have been written yet.")
    else:
        latest = audit.iloc[0]
        status = str(latest.get("status", "UNKNOWN")).upper()
        status_color = ORANGE if status in ("FAILED", "RUNNING") else "#D1D5DB"
        st.markdown(
            f"<span class='status-dot'></span><span style='color:{status_color};font-weight:700'>{status}</span>"
            f"<span class='small-note'> &nbsp; Latest run status</span>",
            unsafe_allow_html=True,
        )
        st.dataframe(audit, use_container_width=True, hide_index=True)
except Exception as exc:
    st.warning("Pipeline history is not available. Confirm that `public.pipeline_audit` exists and matches the database contract.")
    with st.expander("Technical details"):
        st.code(str(exc))

st.markdown('<div class="section-rule"></div>', unsafe_allow_html=True)
st.markdown(
    "<div class='small-note'>SEISMIC INTELLIGENCE · DATA SOURCE: USGS · DATABASE: SUPABASE POSTGRESQL · "
    "TIME STANDARD: UTC · Orange is reserved for magnitude emphasis, alerts and operational status.</div>",
    unsafe_allow_html=True,
)
