"""
System Health Page
====================
Pipeline health monitoring: events/sec throughput, consumer lag,
DLQ rates, late arrival tracking, and watermark status.
"""

import os
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient

st.set_page_config(page_title="System Health", page_icon="💚", layout="wide")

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
        background: linear-gradient(135deg, #059669 0%, #06B6D4 100%);
        padding: 1.2rem 1.5rem;
        border-radius: 12px;
        margin-bottom: 1.5rem;
    }
    .page-header h2 { color: white; margin: 0; font-weight: 600; }
    .page-header p { color: rgba(255,255,255,0.8); margin: 0.2rem 0 0 0; font-size: 0.9rem; }

    .health-card {
        background: rgba(26, 26, 62, 0.7);
        backdrop-filter: blur(20px);
        border: 1px solid rgba(6, 182, 212, 0.2);
        border-radius: 12px;
        padding: 1rem;
        text-align: center;
    }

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
        <h2>💚 System Health</h2>
        <p>Pipeline throughput, DLQ monitoring, and infrastructure status</p>
    </div>
    """,
    unsafe_allow_html=True,
)


@st.fragment(run_every=f"{REFRESH_INTERVAL}s")
def system_health_dashboard():
    try:
        client = get_mongo_client()
        db = client[MONGO_DATABASE]
        now = datetime.now(timezone.utc)

        # ── Fetch metrics ────────────────────────────────────
        recent_metrics = list(
            db.metrics.find({"timestamp": {"$gte": now - timedelta(minutes=30)}})
            .sort("timestamp", -1)
            .limit(200)
        )

        # ── Top-Level Health Metrics ─────────────────────────
        st.markdown("### 📊 Pipeline Throughput")

        m1, m2, m3, m4 = st.columns(4)

        # Calculate events/sec from metrics
        eps_metrics = [
            m for m in recent_metrics if m.get("metric_name") == "events_per_second"
        ]
        if eps_metrics:
            latest_eps = eps_metrics[0].get("value", 0)
            with m1:
                st.metric("⚡ Events/sec", f"{latest_eps:.1f}")
        else:
            with m1:
                st.metric("⚡ Events/sec", "—")

        # Anomaly detection rate
        anomaly_metrics = [
            m for m in recent_metrics if m.get("metric_name") == "anomalies_detected"
        ]
        if anomaly_metrics:
            with m2:
                st.metric(
                    "🚨 Anomalies Detected",
                    f"{anomaly_metrics[0].get('value', 0):.0f}",
                )
        else:
            with m2:
                st.metric("🚨 Anomalies Detected", "—")

        # DLQ rate
        dlq_metrics = [
            m for m in recent_metrics if m.get("metric_name") == "dlq_events"
        ]
        dlq_total = db.dlq_events.count_documents({})
        with m3:
            st.metric("📭 DLQ Events", dlq_total)

        # Late arrivals
        late_metrics = [
            m for m in recent_metrics if m.get("metric_name") == "late_events"
        ]
        if late_metrics:
            late_pct = late_metrics[0].get("metadata", {}).get("percentage", 0)
            with m4:
                st.metric("⏰ Late Events", f"{late_pct:.1f}%")
        else:
            with m4:
                st.metric("⏰ Late Events", "—")

        st.markdown("---")

        # ── Throughput Chart ─────────────────────────────────
        chart1, chart2 = st.columns(2)

        with chart1:
            st.markdown("##### Events Per Second (30 min)")
            if eps_metrics:
                eps_df = pd.DataFrame(
                    [
                        {
                            "timestamp": m["timestamp"],
                            "clickstream": m.get("metadata", {}).get(
                                "clickstream", 0
                            ),
                            "transactions": m.get("metadata", {}).get(
                                "transactions", 0
                            ),
                        }
                        for m in eps_metrics
                    ]
                )
                eps_df = eps_df.sort_values("timestamp")

                fig_eps = go.Figure()
                fig_eps.add_trace(
                    go.Scatter(
                        x=eps_df["timestamp"],
                        y=eps_df["clickstream"],
                        name="Clickstream",
                        fill="tozeroy",
                        line=dict(color="#7C3AED", width=2),
                        fillcolor="rgba(124,58,237,0.1)",
                    )
                )
                fig_eps.add_trace(
                    go.Scatter(
                        x=eps_df["timestamp"],
                        y=eps_df["transactions"],
                        name="Transactions",
                        fill="tozeroy",
                        line=dict(color="#06B6D4", width=2),
                        fillcolor="rgba(6,182,212,0.1)",
                    )
                )
                fig_eps.update_layout(
                    plot_bgcolor="rgba(0,0,0,0)",
                    paper_bgcolor="rgba(0,0,0,0)",
                    font=dict(color="#E2E8F0"),
                    margin=dict(t=20, b=40, l=40, r=20),
                    height=300,
                    xaxis=dict(gridcolor="rgba(255,255,255,0.05)"),
                    yaxis=dict(gridcolor="rgba(255,255,255,0.05)", title="Events"),
                    legend=dict(orientation="h", yanchor="bottom", y=1.02),
                )
                st.plotly_chart(fig_eps, use_container_width=True)
            else:
                st.info("Waiting for throughput metrics...")

        with chart2:
            st.markdown("##### DLQ Error Types")
            # Aggregate DLQ events by error type
            dlq_pipeline = [
                {
                    "$match": {
                        "received_at": {"$gte": now - timedelta(hours=1)}
                    }
                },
                {"$group": {"_id": "$error_type", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
            ]
            dlq_agg = list(db.dlq_events.aggregate(dlq_pipeline))

            if dlq_agg:
                dlq_df = pd.DataFrame(dlq_agg)
                dlq_df.columns = ["error_type", "count"]

                fig_dlq = go.Figure(
                    data=[
                        go.Bar(
                            x=dlq_df["error_type"],
                            y=dlq_df["count"],
                            marker=dict(
                                color=["#EF4444", "#F59E0B", "#3B82F6", "#8B5CF6"][
                                    : len(dlq_df)
                                ],
                            ),
                        )
                    ]
                )
                fig_dlq.update_layout(
                    plot_bgcolor="rgba(0,0,0,0)",
                    paper_bgcolor="rgba(0,0,0,0)",
                    font=dict(color="#E2E8F0"),
                    margin=dict(t=20, b=40, l=40, r=20),
                    height=300,
                    xaxis=dict(gridcolor="rgba(255,255,255,0.05)"),
                    yaxis=dict(gridcolor="rgba(255,255,255,0.05)", title="Count"),
                )
                st.plotly_chart(fig_dlq, use_container_width=True)
            else:
                st.info("No DLQ events in the last hour")

        st.markdown("---")

        # ── Anomaly Detection Performance ────────────────────
        st.markdown("### 🎯 Detection Performance")

        perf1, perf2 = st.columns(2)

        with perf1:
            st.markdown("##### Anomalies by Source Over Time")
            anomaly_timeline = list(
                db.anomalies.aggregate(
                    [
                        {"$match": {"detected_at": {"$gte": now - timedelta(minutes=30)}}},
                        {
                            "$group": {
                                "_id": {
                                    "source": "$source",
                                    "minute": {
                                        "$dateToString": {
                                            "format": "%Y-%m-%dT%H:%M",
                                            "date": "$detected_at",
                                        }
                                    },
                                },
                                "count": {"$sum": 1},
                            }
                        },
                        {"$sort": {"_id.minute": 1}},
                    ]
                )
            )

            if anomaly_timeline:
                timeline_df = pd.DataFrame(
                    [
                        {
                            "minute": r["_id"]["minute"],
                            "source": r["_id"]["source"],
                            "count": r["count"],
                        }
                        for r in anomaly_timeline
                    ]
                )
                timeline_df["minute"] = pd.to_datetime(timeline_df["minute"])

                fig_at = px.line(
                    timeline_df,
                    x="minute",
                    y="count",
                    color="source",
                    color_discrete_map={
                        "clickstream": "#7C3AED",
                        "transaction": "#06B6D4",
                    },
                    markers=True,
                )
                fig_at.update_layout(
                    plot_bgcolor="rgba(0,0,0,0)",
                    paper_bgcolor="rgba(0,0,0,0)",
                    font=dict(color="#E2E8F0"),
                    margin=dict(t=20, b=40, l=40, r=20),
                    height=300,
                    xaxis=dict(gridcolor="rgba(255,255,255,0.05)", title=""),
                    yaxis=dict(gridcolor="rgba(255,255,255,0.05)", title="Count"),
                    legend=dict(orientation="h", yanchor="bottom", y=1.02),
                )
                st.plotly_chart(fig_at, use_container_width=True)
            else:
                st.info("Waiting for anomaly data...")

        with perf2:
            st.markdown("##### Top Anomalous Users (Last Hour)")
            top_users = list(
                db.anomalies.aggregate(
                    [
                        {"$match": {"detected_at": {"$gte": now - timedelta(hours=1)}}},
                        {"$group": {"_id": "$user_id", "count": {"$sum": 1}}},
                        {"$sort": {"count": -1}},
                        {"$limit": 10},
                    ]
                )
            )

            if top_users:
                users_df = pd.DataFrame(top_users)
                users_df.columns = ["User ID", "Anomaly Count"]

                fig_users = go.Figure(
                    data=[
                        go.Bar(
                            x=users_df["Anomaly Count"],
                            y=users_df["User ID"],
                            orientation="h",
                            marker=dict(
                                color=users_df["Anomaly Count"],
                                colorscale="Magma",
                            ),
                        )
                    ]
                )
                fig_users.update_layout(
                    plot_bgcolor="rgba(0,0,0,0)",
                    paper_bgcolor="rgba(0,0,0,0)",
                    font=dict(color="#E2E8F0"),
                    margin=dict(t=20, b=40, l=100, r=20),
                    height=300,
                    xaxis=dict(
                        gridcolor="rgba(255,255,255,0.05)", title="Anomalies"
                    ),
                    yaxis=dict(autorange="reversed"),
                )
                st.plotly_chart(fig_users, use_container_width=True)
            else:
                st.info("No anomalous users in the last hour")

        # ── Recent DLQ Events Table ──────────────────────────
        st.markdown("---")
        st.markdown("### 📭 Recent Dead Letter Queue Events")

        dlq_events = list(
            db.dlq_events.find()
            .sort("received_at", -1)
            .limit(20)
        )

        if dlq_events:
            dlq_table = pd.DataFrame(
                [
                    {
                        "Time": e.get("received_at", "").strftime("%H:%M:%S")
                        if hasattr(e.get("received_at", ""), "strftime")
                        else str(e.get("received_at", "")),
                        "Error Type": e.get("error_type", ""),
                        "Source Topic": e.get("source_topic", ""),
                        "Partition": e.get("source_partition", ""),
                        "Error": str(e.get("error_message", ""))[:100],
                    }
                    for e in dlq_events
                ]
            )
            st.dataframe(dlq_table, use_container_width=True, height=300)
        else:
            st.success("✅ No DLQ events — all events are processing cleanly!")

    except Exception as e:
        st.error(f"Error loading system health data: {e}")


system_health_dashboard()
