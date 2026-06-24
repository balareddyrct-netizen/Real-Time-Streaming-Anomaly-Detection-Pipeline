"""
Streamlit Dashboard — Main Application
========================================
Real-time anomaly detection dashboard with live-updating visualizations.
Connects to MongoDB for anomaly data and pipeline metrics.
"""

import os
import streamlit as st
from pymongo import MongoClient

# ── Page Configuration ───────────────────────────────────────
st.set_page_config(
    page_title="Anomaly Detection Pipeline",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── MongoDB Connection ───────────────────────────────────────
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://admin:pipeline_secret_2024@mongodb:27017/pipeline?authSource=admin",
)
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "pipeline")


@st.cache_resource
def get_mongo_client():
    """Cached MongoDB client connection."""
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)


# ── Custom CSS ───────────────────────────────────────────────
st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap');

    /* Global font */
    html, body, [class*="st-"] {
        font-family: 'Inter', sans-serif;
    }

    /* Header gradient */
    .main-header {
        background: linear-gradient(135deg, #7C3AED 0%, #3B82F6 50%, #06B6D4 100%);
        padding: 1.5rem 2rem;
        border-radius: 16px;
        margin-bottom: 1.5rem;
        box-shadow: 0 8px 32px rgba(124, 58, 237, 0.3);
    }
    .main-header h1 {
        color: white;
        font-size: 1.8rem;
        font-weight: 700;
        margin: 0;
        letter-spacing: -0.02em;
    }
    .main-header p {
        color: rgba(255, 255, 255, 0.85);
        font-size: 0.95rem;
        margin: 0.3rem 0 0 0;
    }

    /* Metric cards with glassmorphism */
    .metric-card {
        background: rgba(26, 26, 62, 0.7);
        backdrop-filter: blur(20px);
        border: 1px solid rgba(124, 58, 237, 0.2);
        border-radius: 12px;
        padding: 1.25rem;
        text-align: center;
        transition: all 0.3s ease;
    }
    .metric-card:hover {
        border-color: rgba(124, 58, 237, 0.5);
        transform: translateY(-2px);
        box-shadow: 0 8px 24px rgba(124, 58, 237, 0.15);
    }
    .metric-value {
        font-size: 2.2rem;
        font-weight: 700;
        margin: 0.3rem 0;
        background: linear-gradient(135deg, #7C3AED, #3B82F6);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
    }
    .metric-label {
        color: #94A3B8;
        font-size: 0.8rem;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        font-weight: 500;
    }
    .metric-delta {
        font-size: 0.85rem;
        margin-top: 0.25rem;
    }
    .delta-up { color: #EF4444; }
    .delta-down { color: #22C55E; }

    /* Severity badges */
    .severity-critical {
        background: linear-gradient(135deg, #DC2626, #EF4444);
        color: white;
        padding: 3px 10px;
        border-radius: 20px;
        font-size: 0.75rem;
        font-weight: 600;
        display: inline-block;
    }
    .severity-high {
        background: linear-gradient(135deg, #EA580C, #F97316);
        color: white;
        padding: 3px 10px;
        border-radius: 20px;
        font-size: 0.75rem;
        font-weight: 600;
        display: inline-block;
    }
    .severity-medium {
        background: linear-gradient(135deg, #D97706, #F59E0B);
        color: white;
        padding: 3px 10px;
        border-radius: 20px;
        font-size: 0.75rem;
        font-weight: 600;
        display: inline-block;
    }
    .severity-low {
        background: linear-gradient(135deg, #2563EB, #3B82F6);
        color: white;
        padding: 3px 10px;
        border-radius: 20px;
        font-size: 0.75rem;
        font-weight: 600;
        display: inline-block;
    }

    /* Status indicator */
    .status-dot {
        width: 10px;
        height: 10px;
        border-radius: 50%;
        display: inline-block;
        margin-right: 6px;
        animation: pulse 2s infinite;
    }
    .status-healthy { background: #22C55E; }
    .status-warning { background: #F59E0B; }
    .status-error { background: #EF4444; }

    @keyframes pulse {
        0%, 100% { opacity: 1; }
        50% { opacity: 0.5; }
    }

    /* Sidebar styling */
    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, #0F0F23 0%, #1A1A3E 100%);
    }

    /* Hide Streamlit branding */
    #MainMenu {visibility: hidden;}
    footer {visibility: hidden;}
    header {visibility: hidden;}

    /* Table styling */
    .stDataFrame {
        border-radius: 12px;
        overflow: hidden;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# ── Main Header ──────────────────────────────────────────────
st.markdown(
    """
    <div class="main-header">
        <h1>🛡️ Real-Time Anomaly Detection Pipeline</h1>
        <p>Streaming e-commerce clickstream & financial transaction monitoring</p>
    </div>
    """,
    unsafe_allow_html=True,
)

# ── Quick Overview Metrics ───────────────────────────────────
try:
    client = get_mongo_client()
    db = client[MONGO_DATABASE]

    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc)

    # Count anomalies in different time windows
    anomalies_1m = db.anomalies.count_documents(
        {"detected_at": {"$gte": now - timedelta(minutes=1)}}
    )
    anomalies_5m = db.anomalies.count_documents(
        {"detected_at": {"$gte": now - timedelta(minutes=5)}}
    )
    anomalies_1h = db.anomalies.count_documents(
        {"detected_at": {"$gte": now - timedelta(hours=1)}}
    )
    total_anomalies = db.anomalies.count_documents({})

    # DLQ count
    dlq_count = db.dlq_events.count_documents({})

    # Critical count
    critical_count = db.anomalies.count_documents(
        {
            "severity": "CRITICAL",
            "detected_at": {"$gte": now - timedelta(hours=1)},
        }
    )

    # Display metrics
    col1, col2, col3, col4, col5, col6 = st.columns(6)

    with col1:
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">Last 1 Min</div>
                <div class="metric-value">{anomalies_1m}</div>
                <div class="metric-label">Anomalies</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col2:
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">Last 5 Min</div>
                <div class="metric-value">{anomalies_5m}</div>
                <div class="metric-label">Anomalies</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col3:
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">Last 1 Hour</div>
                <div class="metric-value">{anomalies_1h}</div>
                <div class="metric-label">Anomalies</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col4:
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">Total</div>
                <div class="metric-value">{total_anomalies}</div>
                <div class="metric-label">All Time</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col5:
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">Critical</div>
                <div class="metric-value" style="background: linear-gradient(135deg, #DC2626, #EF4444); -webkit-background-clip: text; -webkit-text-fill-color: transparent;">{critical_count}</div>
                <div class="metric-label">Last Hour</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col6:
        st.markdown(
            f"""
            <div class="metric-card">
                <div class="metric-label">DLQ</div>
                <div class="metric-value" style="background: linear-gradient(135deg, #D97706, #F59E0B); -webkit-background-clip: text; -webkit-text-fill-color: transparent;">{dlq_count}</div>
                <div class="metric-label">Dead Letters</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown("---")

    # ── Pipeline Status ──────────────────────────────────────
    st.markdown("### 📡 Pipeline Status")

    status_col1, status_col2, status_col3 = st.columns(3)

    with status_col1:
        # Check if recent events exist (pipeline active)
        recent_anomalies = db.anomalies.count_documents(
            {"detected_at": {"$gte": now - timedelta(minutes=2)}}
        )
        if recent_anomalies > 0:
            st.markdown(
                '<span class="status-dot status-healthy"></span> **Data Ingestion**: Active',
                unsafe_allow_html=True,
            )
        else:
            st.markdown(
                '<span class="status-dot status-warning"></span> **Data Ingestion**: Waiting',
                unsafe_allow_html=True,
            )

    with status_col2:
        if total_anomalies > 0:
            st.markdown(
                '<span class="status-dot status-healthy"></span> **Anomaly Detection**: Active',
                unsafe_allow_html=True,
            )
        else:
            st.markdown(
                '<span class="status-dot status-warning"></span> **Anomaly Detection**: Initializing',
                unsafe_allow_html=True,
            )

    with status_col3:
        st.markdown(
            '<span class="status-dot status-healthy"></span> **Dashboard**: Connected',
            unsafe_allow_html=True,
        )

    st.markdown("---")
    st.markdown(
        "👈 **Navigate** to the pages in the sidebar to explore live anomalies, "
        "system health, and historical analysis."
    )

except Exception as e:
    st.error(f"⚠️ Unable to connect to MongoDB: {e}")
    st.info(
        "Make sure the pipeline is running with `docker-compose up`. "
        "The dashboard will auto-refresh once the connection is established."
    )
