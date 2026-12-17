import pandas as pd
import plotly.express as px
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
import streamlit as st

st.set_page_config(
    page_title="Earthquake Monitoring", page_icon="🌍", layout="wide"
)
st.title("🌍 Global Earthquake Monitoring Dashboard")
st.caption(
    "Pipeline: USGS API → PySpark (Google Colab) → Supabase PostgreSQL →"
    " Streamlit Cloud"
)


@st.cache_resource
def get_engine():
    cfg = st.secrets["database"]
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=cfg["user"],
        password=cfg["password"],
        host=cfg["host"],
        port=int(cfg["port"]),
        database=cfg["dbname"],
        query={"sslmode": "require"},
    )
    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=60)
def load_data():
    engine = get_engine()
    with engine.connect() as conn:
        df_clean = pd.read_sql(
            text("SELECT * FROM public.earthquakes_clean ORDER BY event_time DESC"),
            conn,
        )
        df_summary = pd.read_sql(
            text(
                "SELECT * FROM public.earthquakes_summary ORDER BY total_events DESC"
            ),
            conn,
        )
        df_depth_summary = pd.read_sql(
            text(
                "SELECT * FROM public.earthquakes_depth_summary ORDER BY total_events DESC"
            ),
            conn,
        )
    return df_clean, df_summary, df_depth_summary


if st.button("🔄 Refresh Data from Supabase"):
    st.cache_data.clear()

df_clean, df_summary, df_depth_summary = load_data()

# Sidebar filters
st.sidebar.header("Filter Data")
min_mag = st.sidebar.slider("Minimum Magnitude", 0.0, 8.0, 2.0, 0.5)

# NEW: Magnitude Category Filter
mag_categories = sorted(df_clean["magnitude_category"].dropna().unique().tolist())
selected_mag_cats = st.sidebar.multiselect(
    "Magnitude Category",
    options=mag_categories,
    default=mag_categories,
)

search_place = st.sidebar.text_input(
    "Search Location (e.g., Alaska, Japan)"
)

# Apply filters
filtered = df_clean[df_clean["magnitude"] >= min_mag].copy()
if selected_mag_cats:
    filtered = filtered[filtered["magnitude_category"].isin(selected_mag_cats)]
if search_place:
    filtered = filtered[
        filtered["place"].str.contains(search_place, case=False, na=False)
    ]

# KPI Metrics
c1, c2, c3, c4 = st.columns(4)
c1.metric("Total Events", len(filtered))
c2.metric(
    "Average Magnitude",
    f"{filtered['magnitude'].mean():.2f}" if len(filtered) else "0.00",
)
c3.metric(
    "Max Magnitude",
    f"{filtered['magnitude'].max():.2f}" if len(filtered) else "0.00",
)
c4.metric(
    "Tsunami Alerts",
    int(filtered["tsunami"].fillna(0).sum()) if len(filtered) else 0,
)

# Charts Row 1: Magnitude Summary & Map
col_left, col_right = st.columns([1, 1.3])
with col_left:
    st.subheader("Events by Magnitude Category")
    fig_bar = px.bar(
        df_summary,
        x="magnitude_category",
        y="total_events",
        color="magnitude_category",
        text="total_events",
    )
    st.plotly_chart(fig_bar, use_container_width=True)

with col_right:
    st.subheader("Earthquake Epicenter Map")
    if len(filtered) > 0:
        st.map(filtered.rename(columns={"latitude": "lat", "longitude": "lon"}))

# Charts Row 2: Depth Distribution
st.subheader("Depth Category Distribution")
fig_depth = px.bar(
    df_depth_summary,
    x="depth_category",
    y="total_events",
    color="depth_category",
    text="total_events",
    hover_data=["average_magnitude"],
    labels={
        "depth_category": "Depth Category",
        "total_events": "Total Events",
        "average_magnitude": "Avg Magnitude",
    },
)
st.plotly_chart(fig_depth, use_container_width=True)

st.subheader("Cleaned Earthquake Records")
st.dataframe(filtered, use_container_width=True)