import sqlite3
import pandas as pd
import streamlit as st
import plotly.express as px

st.set_page_config(page_title="NYC Taxi Realtime Dashboard", layout="wide")
st.title("NYC Taxi Realtime Analytics Dashboard (Hot Path)")

DB_PATH = "data/realtime.db"

def load_data():
    conn = sqlite3.connect(DB_PATH)
    events_df = pd.read_sql_query("SELECT * FROM processed_events", conn)
    active_count = pd.read_sql_query("SELECT COUNT(*) AS cnt FROM active_trips", conn).iloc[0]["cnt"]
    alerts_df = pd.read_sql_query("SELECT * FROM trip_alerts", conn)
    conn.close()
    return events_df, active_count, alerts_df

events_df, active_count, alerts_df = load_data()

# KPI Cards
started_df = events_df[events_df["event_type"] == "trip.started"].copy()
ended_df = events_df[events_df["event_type"] == "trip.ended"].copy()
avg_duration = ended_df["trip_duration"].mean() if not ended_df.empty else 0

col1, col2, col3, col4 = st.columns(4)
col1.metric("Tổng chuyến bắt đầu", f"{len(started_df):,}")
col2.metric("Chuyến đang hoạt động (Active)", f"{int(active_count):,}")
col3.metric("Thời lượng TB (giây)", f"{avg_duration:.1f}s")
col4.metric("Cảnh báo bất thường", f"{len(alerts_df):,}")

st.divider()

# Biểu đồ 1: Số chuyến bắt đầu theo thời gian (giờ)
left, right = st.columns(2)
with left:
    st.subheader("Số chuyến bắt đầu theo giờ")
    if not started_df.empty:
        started_df["event_time"] = pd.to_datetime(started_df["event_time"])
        started_df["hour"] = started_df["event_time"].dt.hour
        hourly = started_df.groupby("hour").size().reset_index(name="trips")
        fig1 = px.line(hourly, x="hour", y="trips", markers=True, labels={"hour": "Giờ trong ngày", "trips": "Số chuyến"})
        st.plotly_chart(fig1, use_container_width=True)

# Biểu đồ 2: Top 10 khu vực đón khách (pickup_grid)
with right:
    st.subheader("Top 10 khu vực đón khách đông nhất")
    if not started_df.empty:
        top_grids = started_df["pickup_grid"].value_counts().head(10).reset_index()
        top_grids.columns = ["pickup_grid", "trips"]
        fig2 = px.bar(top_grids, x="pickup_grid", y="trips", labels={"pickup_grid": "Lưới tọa độ", "trips": "Số chuyến"})
        st.plotly_chart(fig2, use_container_width=True)

# Bảng cảnh báo
st.subheader("Danh sách cảnh báo bất thường (Trip Alerts)")
if alerts_df.empty:
    st.info("Hiện chưa có chuyến đi bất thường nào được ghi nhận.")
else:
    st.dataframe(alerts_df, use_container_width=True)