from __future__ import annotations

import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


@st.cache_resource
def get_engine():
    """Create a pooled PostgreSQL connection from Streamlit secrets."""
    cfg = st.secrets["database"]
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=cfg["user"],
        password=cfg["password"],
        host=cfg["host"],
        port=int(cfg.get("port", 5432)),
        database=cfg.get("dbname", "postgres"),
        query={"sslmode": "require"},
    )
    return create_engine(
        url,
        pool_pre_ping=True,
        pool_recycle=1800,
        pool_size=3,
        max_overflow=2,
        connect_args={"connect_timeout": 10},
    )


def query_df(sql: str, params: dict | None = None) -> pd.DataFrame:
    engine = get_engine()
    with engine.connect() as conn:
        return pd.read_sql_query(text(sql), conn, params=params or {})


def query_scalar(sql: str, params: dict | None = None):
    engine = get_engine()
    with engine.connect() as conn:
        return conn.execute(text(sql), params or {}).scalar()


@st.cache_data(ttl=300, show_spinner=False)
def get_filter_options() -> dict:
    """Load only distinct filter values and numeric bounds, never the full fact table."""
    sql = """
    SELECT
      (SELECT ARRAY(SELECT DISTINCT country FROM public.earthquakes_clean
                    WHERE country IS NOT NULL ORDER BY country)) AS countries,
      (SELECT ARRAY(SELECT DISTINCT region FROM public.earthquakes_clean
                    WHERE region IS NOT NULL ORDER BY region)) AS regions,
      (SELECT ARRAY(SELECT DISTINCT magnitude_category FROM public.earthquakes_clean
                    WHERE magnitude_category IS NOT NULL ORDER BY magnitude_category)) AS magnitude_categories,
      (SELECT ARRAY(SELECT DISTINCT depth_category FROM public.earthquakes_clean
                    WHERE depth_category IS NOT NULL ORDER BY depth_category)) AS depth_categories,
      (SELECT ARRAY(SELECT DISTINCT alert FROM public.earthquakes_clean
                    WHERE alert IS NOT NULL ORDER BY alert)) AS alerts,
      (SELECT ARRAY(SELECT DISTINCT event_type FROM public.earthquakes_clean
                    WHERE event_type IS NOT NULL ORDER BY event_type)) AS event_types,
      (SELECT MIN(magnitude) FROM public.earthquakes_clean) AS min_magnitude,
      (SELECT MAX(magnitude) FROM public.earthquakes_clean) AS max_magnitude,
      (SELECT MIN(depth_km) FROM public.earthquakes_clean WHERE depth_km IS NOT NULL) AS min_depth,
      (SELECT MAX(depth_km) FROM public.earthquakes_clean WHERE depth_km IS NOT NULL) AS max_depth
    """
    with get_engine().connect() as conn:
        row = conn.execute(text(sql)).mappings().first()
    row = dict(row or {})
    return {
        "countries": row.get("countries") or [],
        "regions": row.get("regions") or [],
        "magnitude_categories": row.get("magnitude_categories") or [],
        "depth_categories": row.get("depth_categories") or [],
        "alerts": row.get("alerts") or [],
        "event_types": row.get("event_types") or [],
        "magnitude_bounds": (row.get("min_magnitude"), row.get("max_magnitude")),
        "depth_bounds": (row.get("min_depth"), row.get("max_depth")),
    }


@st.cache_data(ttl=300, show_spinner=False)
def get_time_bounds() -> dict:
    sql = """
    SELECT
      MIN((event_time AT TIME ZONE 'UTC')::date) AS min_date,
      MAX((event_time AT TIME ZONE 'UTC')::date) AS max_date
    FROM public.earthquakes_clean
    WHERE event_time IS NOT NULL
    """
    with get_engine().connect() as conn:
        row = conn.execute(text(sql)).mappings().first()
    row = dict(row or {})
    return {"min_date": row.get("min_date"), "max_date": row.get("max_date")}
