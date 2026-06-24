"""
Historical Analysis Page
==========================
Query the MinIO data lake for historical trend analysis across
Parquet-stored raw events and MongoDB anomaly data.
"""

import os
import io
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient

st.set_page_config(page_title="Historical Analysis", page_icon="📈", layout="wide")

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://admin:pipeline_secret_2024@mongodb:27017/pipeline?authSource=admin",
)
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "pipeline")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET = os.getenv("MINIO_BUCKET_NAME", "data-lake")
MINIO_USE_SSL = os.getenv("MINIO_USE_SSL", "false").lower() == "true"


@st.cache_resource
def get_mongo_client():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)


# ── Custom CSS ───────────────────────────────────────────────
st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap');
    html, body, [class*="st-"] { font-family: 'Inter', sans-serif; }

    .page-header {
        background: linear-gradient(135deg, #7C3AED 0%, #2563EB 100%);
        padding: 1.2rem 1.5rem;
        border-radius: 12px;
        margin-bottom: 1.5rem;
    }
    .page-header h2 { color: white; margin: 0; font-weight: 600; }
    .page-header p { color: rgba(255,255,255,0.8); margin: 0.2rem 0 0 0; font-size: 0.9rem; }

    #MainMenu {visibility: hidden;}
    footer {visibility: hidden;}
    header {visibility: hidden;}
    </style>
    """,
    unsafe_allow_html=True,
)

st.markdown(
    """
    <div class="page-header">
        <h2>📈 Historical Analysis</h2>
        <p>Deep-dive into anomaly trends, user behavior, and data lake insights</p>
    </div>
    """,
    unsafe_allow_html=True,
)


try:
    client = get_mongo_client()
    db = client[MONGO_DATABASE]
    now = datetime.now(timezone.utc)

    # ── Time Range Selector ──────────────────────────────────
    col1, col2 = st.columns([1, 3])
    with col1:
        lookback = st.selectbox(
            "📅 Analysis Period",
            ["Last 1 Hour", "Last 6 Hours", "Last 24 Hours", "All Time"],
            index=0,
        )

    lookback_map = {
        "Last 1 Hour": timedelta(hours=1),
        "Last 6 Hours": timedelta(hours=6),
        "Last 24 Hours": timedelta(hours=24),
        "All Time": timedelta(days=365),
    }
    time_filter = now - lookback_map[lookback]

    # ── Anomaly Trend Analysis ───────────────────────────────
    st.markdown("### 📊 Anomaly Trends")

    # Aggregate by 5-minute buckets
    trend_pipeline = [
        {"$match": {"detected_at": {"$gte": time_filter}}},
        {
            "$group": {
                "_id": {
                    "bucket": {
                        "$dateToString": {
                            "format": "%Y-%m-%dT%H:%M",
                            "date": {
                                "$dateTrunc": {
                                    "date": "$detected_at",
                                    "unit": "minute",
                                    "binSize": 5,
                                }
                            },
                        }
                    },
                    "severity": "$severity",
                },
                "count": {"$sum": 1},
            }
        },
        {"$sort": {"_id.bucket": 1}},
    ]

    trend_data = list(db.anomalies.aggregate(trend_pipeline))

    if trend_data:
        trend_df = pd.DataFrame(
            [
                {
                    "time": r["_id"]["bucket"],
                    "severity": r["_id"]["severity"],
                    "count": r["count"],
                }
                for r in trend_data
            ]
        )
        trend_df["time"] = pd.to_datetime(trend_df["time"])

        severity_colors = {
            "CRITICAL": "#DC2626",
            "HIGH": "#F97316",
            "MEDIUM": "#F59E0B",
            "LOW": "#3B82F6",
        }

        fig_trend = px.area(
            trend_df,
            x="time",
            y="count",
            color="severity",
            color_discrete_map=severity_colors,
        )
        fig_trend.update_layout(
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            font=dict(color="#E2E8F0"),
            margin=dict(t=20, b=40, l=40, r=20),
            height=350,
            xaxis=dict(gridcolor="rgba(255,255,255,0.05)", title="Time"),
            yaxis=dict(gridcolor="rgba(255,255,255,0.05)", title="Anomaly Count"),
            legend=dict(orientation="h", yanchor="bottom", y=1.02),
        )
        st.plotly_chart(fig_trend, use_container_width=True)
    else:
        st.info("No historical anomaly data available yet.")

    st.markdown("---")

    # ── Geo Distribution ─────────────────────────────────────
    st.markdown("### 🌍 Geographic Distribution of Anomalies")

    geo_col1, geo_col2 = st.columns(2)

    with geo_col1:
        st.markdown("##### By Country")
        geo_pipeline = [
            {"$match": {"detected_at": {"$gte": time_filter}}},
            {
                "$group": {
                    "_id": "$triggering_event.geo_country",
                    "count": {"$sum": 1},
                }
            },
            {"$sort": {"count": -1}},
            {"$limit": 15},
        ]
        geo_data = list(db.anomalies.aggregate(geo_pipeline))

        if geo_data:
            geo_df = pd.DataFrame(geo_data)
            geo_df.columns = ["country", "count"]
            geo_df = geo_df[geo_df["country"].notna()]

            fig_geo = px.choropleth(
                geo_df,
                locations="country",
                locationmode="ISO-3",
                color="count",
                color_continuous_scale="Magma",
                projection="natural earth",
            )
            fig_geo.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                font=dict(color="#E2E8F0"),
                margin=dict(t=20, b=20, l=20, r=20),
                height=350,
                geo=dict(
                    bgcolor="rgba(0,0,0,0)",
                    lakecolor="rgba(0,0,0,0)",
                    landcolor="rgba(26,26,62,0.5)",
                    showocean=True,
                    oceancolor="rgba(15,15,35,0.8)",
                ),
            )
            st.plotly_chart(fig_geo, use_container_width=True)
        else:
            st.info("No geographic data available")

    with geo_col2:
        st.markdown("##### Top Countries Table")
        if geo_data:
            country_df = pd.DataFrame(geo_data)
            country_df.columns = ["Country Code", "Anomaly Count"]
            country_df = country_df[country_df["Country Code"].notna()]
            st.dataframe(country_df, use_container_width=True, height=350)
        else:
            st.info("No geographic data available")

    st.markdown("---")

    # ── User Risk Analysis ───────────────────────────────────
    st.markdown("### 👤 User Risk Analysis")

    user_col1, user_col2 = st.columns(2)

    with user_col1:
        st.markdown("##### Highest Risk Users")
        risk_pipeline = [
            {"$match": {"detected_at": {"$gte": time_filter}}},
            {
                "$group": {
                    "_id": "$user_id",
                    "total_anomalies": {"$sum": 1},
                    "critical_count": {
                        "$sum": {
                            "$cond": [{"$eq": ["$severity", "CRITICAL"]}, 1, 0]
                        }
                    },
                    "high_count": {
                        "$sum": {
                            "$cond": [{"$eq": ["$severity", "HIGH"]}, 1, 0]
                        }
                    },
                    "types": {"$addToSet": "$anomaly_type"},
                    "last_seen": {"$max": "$detected_at"},
                }
            },
            {"$sort": {"total_anomalies": -1}},
            {"$limit": 15},
        ]
        risk_data = list(db.anomalies.aggregate(risk_pipeline))

        if risk_data:
            risk_df = pd.DataFrame(
                [
                    {
                        "User ID": r["_id"],
                        "Total": r["total_anomalies"],
                        "Critical": r["critical_count"],
                        "High": r["high_count"],
                        "Types": ", ".join(r["types"][:3]),
                        "Last Seen": r["last_seen"].strftime("%H:%M:%S")
                        if hasattr(r["last_seen"], "strftime")
                        else str(r["last_seen"]),
                    }
                    for r in risk_data
                ]
            )
            st.dataframe(risk_df, use_container_width=True, height=400)
        else:
            st.info("No user risk data available")

    with user_col2:
        st.markdown("##### Anomaly Type Heatmap")
        heatmap_pipeline = [
            {"$match": {"detected_at": {"$gte": time_filter}}},
            {
                "$group": {
                    "_id": {"type": "$anomaly_type", "source": "$source"},
                    "count": {"$sum": 1},
                }
            },
        ]
        heatmap_data = list(db.anomalies.aggregate(heatmap_pipeline))

        if heatmap_data:
            heatmap_df = pd.DataFrame(
                [
                    {
                        "Anomaly Type": r["_id"]["type"],
                        "Source": r["_id"]["source"],
                        "Count": r["count"],
                    }
                    for r in heatmap_data
                ]
            )

            pivot = heatmap_df.pivot_table(
                index="Anomaly Type",
                columns="Source",
                values="Count",
                fill_value=0,
            )

            fig_hm = go.Figure(
                data=go.Heatmap(
                    z=pivot.values,
                    x=pivot.columns.tolist(),
                    y=pivot.index.tolist(),
                    colorscale="Viridis",
                    texttemplate="%{z}",
                    textfont=dict(size=14, color="white"),
                )
            )
            fig_hm.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                font=dict(color="#E2E8F0"),
                margin=dict(t=20, b=40, l=120, r=20),
                height=400,
            )
            st.plotly_chart(fig_hm, use_container_width=True)
        else:
            st.info("No heatmap data available")

    st.markdown("---")

    # ── Data Lake Info ───────────────────────────────────────
    st.markdown("### 🗄️ Data Lake Status")

    try:
        from minio import Minio

        minio_client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            secure=MINIO_USE_SSL,
        )

        lake_col1, lake_col2 = st.columns(2)

        with lake_col1:
            st.markdown("##### Clickstream Parquet Files")
            cs_objects = list(
                minio_client.list_objects(MINIO_BUCKET, prefix="clickstream/", recursive=True)
            )
            if cs_objects:
                cs_info = [
                    {
                        "File": obj.object_name.split("/")[-1],
                        "Size (KB)": round(obj.size / 1024, 1) if obj.size else 0,
                        "Modified": obj.last_modified.strftime("%Y-%m-%d %H:%M")
                        if obj.last_modified
                        else "",
                    }
                    for obj in cs_objects[-20:]
                ]
                st.dataframe(pd.DataFrame(cs_info), use_container_width=True)
                st.caption(f"Total files: {len(cs_objects)}")
            else:
                st.info("No clickstream Parquet files yet")

        with lake_col2:
            st.markdown("##### Transaction Parquet Files")
            tx_objects = list(
                minio_client.list_objects(MINIO_BUCKET, prefix="transactions/", recursive=True)
            )
            if tx_objects:
                tx_info = [
                    {
                        "File": obj.object_name.split("/")[-1],
                        "Size (KB)": round(obj.size / 1024, 1) if obj.size else 0,
                        "Modified": obj.last_modified.strftime("%Y-%m-%d %H:%M")
                        if obj.last_modified
                        else "",
                    }
                    for obj in tx_objects[-20:]
                ]
                st.dataframe(pd.DataFrame(tx_info), use_container_width=True)
                st.caption(f"Total files: {len(tx_objects)}")
            else:
                st.info("No transaction Parquet files yet")

    except Exception as e:
        st.warning(f"Could not connect to MinIO data lake: {e}")
        st.info("MinIO data lake status will be available once the pipeline is fully running.")


except Exception as e:
    st.error(f"Error loading historical data: {e}")
    st.info("Make sure the pipeline is running with `docker-compose up`.")
