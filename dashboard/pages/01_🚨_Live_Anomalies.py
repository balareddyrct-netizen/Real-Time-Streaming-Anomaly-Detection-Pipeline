"""
Live Anomalies Page
=====================
Real-time anomaly feed with auto-refreshing charts, severity distribution,
and filterable anomaly table.
"""

import os
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient

st.set_page_config(page_title="Live Anomalies", page_icon="🚨", layout="wide")

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://admin:pipeline_secret_2024@mongodb:27017/pipeline?authSource=admin",
)
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "pipeline")
REFRESH_INTERVAL = int(os.getenv("DASHBOARD_REFRESH_INTERVAL_SEC", "2"))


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
        background: linear-gradient(135deg, #DC2626 0%, #7C3AED 100%);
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
        <h2>🚨 Live Anomalies</h2>
        <p>Real-time anomaly detection feed — auto-refreshes every few seconds</p>
    </div>
    """,
    unsafe_allow_html=True,
)

# ── Color Maps ───────────────────────────────────────────────
SEVERITY_COLORS = {
    "CRITICAL": "#DC2626",
    "HIGH": "#F97316",
    "MEDIUM": "#F59E0B",
    "LOW": "#3B82F6",
}

SOURCE_COLORS = {
    "clickstream": "#7C3AED",
    "transaction": "#06B6D4",
}


# ── Auto-Refreshing Data Fragment ────────────────────────────
@st.fragment(run_every=f"{REFRESH_INTERVAL}s")
def live_anomaly_dashboard():
    try:
        client = get_mongo_client()
        db = client[MONGO_DATABASE]
        now = datetime.now(timezone.utc)

        # ── Filters ──────────────────────────────────────────
        filter_col1, filter_col2, filter_col3, filter_col4 = st.columns(4)

        with filter_col1:
            time_range = st.selectbox(
                "⏱️ Time Range",
                ["Last 5 min", "Last 15 min", "Last 1 hour", "Last 6 hours"],
                index=0,
                key="time_range",
            )

        time_map = {
            "Last 5 min": timedelta(minutes=5),
            "Last 15 min": timedelta(minutes=15),
            "Last 1 hour": timedelta(hours=1),
            "Last 6 hours": timedelta(hours=6),
        }
        time_delta = time_map[time_range]

        with filter_col2:
            severity_filter = st.multiselect(
                "⚡ Severity",
                ["CRITICAL", "HIGH", "MEDIUM", "LOW"],
                default=["CRITICAL", "HIGH", "MEDIUM", "LOW"],
                key="severity",
            )

        with filter_col3:
            source_filter = st.multiselect(
                "📡 Source",
                ["clickstream", "transaction"],
                default=["clickstream", "transaction"],
                key="source",
            )

        with filter_col4:
            anomaly_types = db.anomalies.distinct("anomaly_type")
            type_filter = st.multiselect(
                "🔍 Anomaly Type",
                anomaly_types if anomaly_types else ["All"],
                default=[],
                key="type",
            )

        # Build query
        query = {
            "detected_at": {"$gte": now - time_delta},
            "severity": {"$in": severity_filter},
            "source": {"$in": source_filter},
        }
        if type_filter:
            query["anomaly_type"] = {"$in": type_filter}

        # Fetch anomalies
        anomalies = list(
            db.anomalies.find(query)
            .sort("detected_at", -1)
            .limit(500)
        )

        if not anomalies:
            st.info(
                "🔄 No anomalies detected yet. The pipeline may still be starting up. "
                "This page auto-refreshes — anomalies will appear once data flows."
            )
            return

        df = pd.DataFrame(anomalies)
        df["detected_at"] = pd.to_datetime(df["detected_at"])

        # ── Summary Metrics ──────────────────────────────────
        m1, m2, m3, m4 = st.columns(4)
        with m1:
            st.metric("Total Anomalies", len(df))
        with m2:
            critical = len(df[df["severity"] == "CRITICAL"])
            st.metric("🔴 Critical", critical)
        with m3:
            unique_users = df["user_id"].nunique()
            st.metric("👤 Unique Users", unique_users)
        with m4:
            if len(df) > 1:
                time_span = (df["detected_at"].max() - df["detected_at"].min()).total_seconds()
                rate = len(df) / max(time_span / 60, 1)
                st.metric("📈 Rate/min", f"{rate:.1f}")
            else:
                st.metric("📈 Rate/min", "—")

        st.markdown("---")

        # ── Charts Row ───────────────────────────────────────
        chart_col1, chart_col2 = st.columns(2)

        with chart_col1:
            st.markdown("##### Severity Distribution")
            severity_counts = df["severity"].value_counts()
            fig_sev = go.Figure(
                data=[
                    go.Pie(
                        labels=severity_counts.index.tolist(),
                        values=severity_counts.values.tolist(),
                        marker=dict(
                            colors=[
                                SEVERITY_COLORS.get(s, "#666")
                                for s in severity_counts.index
                            ]
                        ),
                        hole=0.45,
                        textinfo="label+value",
                        textfont=dict(size=13, color="white"),
                    )
                ]
            )
            fig_sev.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                font=dict(color="#E2E8F0"),
                margin=dict(t=20, b=20, l=20, r=20),
                height=300,
                showlegend=False,
            )
            st.plotly_chart(fig_sev, use_container_width=True)

        with chart_col2:
            st.markdown("##### Anomaly Timeline")
            # Group by 30s buckets
            df_time = df.copy()
            df_time["time_bucket"] = df_time["detected_at"].dt.floor("30s")
            timeline = (
                df_time.groupby(["time_bucket", "severity"])
                .size()
                .reset_index(name="count")
            )

            fig_timeline = px.area(
                timeline,
                x="time_bucket",
                y="count",
                color="severity",
                color_discrete_map=SEVERITY_COLORS,
            )
            fig_timeline.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                font=dict(color="#E2E8F0"),
                margin=dict(t=20, b=40, l=40, r=20),
                height=300,
                xaxis=dict(gridcolor="rgba(255,255,255,0.05)", title=""),
                yaxis=dict(gridcolor="rgba(255,255,255,0.05)", title="Count"),
                legend=dict(orientation="h", yanchor="bottom", y=1.02),
            )
            st.plotly_chart(fig_timeline, use_container_width=True)

        # ── Second Charts Row ────────────────────────────────
        chart_col3, chart_col4 = st.columns(2)

        with chart_col3:
            st.markdown("##### By Anomaly Type")
            type_counts = df["anomaly_type"].value_counts().head(8)
            fig_type = go.Figure(
                data=[
                    go.Bar(
                        x=type_counts.values.tolist(),
                        y=type_counts.index.tolist(),
                        orientation="h",
                        marker=dict(
                            color=type_counts.values.tolist(),
                            colorscale="Viridis",
                        ),
                    )
                ]
            )
            fig_type.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                font=dict(color="#E2E8F0"),
                margin=dict(t=20, b=40, l=120, r=20),
                height=300,
                xaxis=dict(gridcolor="rgba(255,255,255,0.05)", title="Count"),
                yaxis=dict(autorange="reversed"),
            )
            st.plotly_chart(fig_type, use_container_width=True)

        with chart_col4:
            st.markdown("##### By Source")
            source_counts = df["source"].value_counts()
            fig_source = go.Figure(
                data=[
                    go.Pie(
                        labels=source_counts.index.tolist(),
                        values=source_counts.values.tolist(),
                        marker=dict(
                            colors=[
                                SOURCE_COLORS.get(s, "#666")
                                for s in source_counts.index
                            ]
                        ),
                        hole=0.5,
                        textinfo="label+percent",
                        textfont=dict(size=13, color="white"),
                    )
                ]
            )
            fig_source.update_layout(
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
                font=dict(color="#E2E8F0"),
                margin=dict(t=20, b=20, l=20, r=20),
                height=300,
                showlegend=False,
            )
            st.plotly_chart(fig_source, use_container_width=True)

        # ── Anomaly Table ────────────────────────────────────
        st.markdown("---")
        st.markdown("##### 📋 Recent Anomalies")

        display_df = df[
            ["detected_at", "severity", "anomaly_type", "source", "user_id", "description"]
        ].copy()
        display_df["detected_at"] = display_df["detected_at"].dt.strftime(
            "%H:%M:%S"
        )
        display_df.columns = [
            "Time",
            "Severity",
            "Type",
            "Source",
            "User ID",
            "Description",
        ]

        # Color code severity
        def severity_style(val):
            colors = {
                "CRITICAL": "background-color: #7F1D1D; color: #FCA5A5",
                "HIGH": "background-color: #7C2D12; color: #FDBA74",
                "MEDIUM": "background-color: #78350F; color: #FDE68A",
                "LOW": "background-color: #1E3A5F; color: #93C5FD",
            }
            return colors.get(val, "")

        styled = display_df.head(50).style.applymap(
            severity_style, subset=["Severity"]
        )
        st.dataframe(
            styled,
            use_container_width=True,
            height=400,
        )

    except Exception as e:
        st.error(f"Error loading anomaly data: {e}")


# Render the auto-refreshing fragment
live_anomaly_dashboard()
