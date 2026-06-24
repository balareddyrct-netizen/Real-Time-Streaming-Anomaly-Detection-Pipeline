# Walkthrough: Real-Time Streaming & Anomaly Detection Pipeline

## What Was Built

A fully Dockerized, production-grade streaming data pipeline with **30+ files** across **5 components**:

### Files Created/Modified

| Component | Files | Purpose |
|-----------|-------|---------|
| Infrastructure | [docker-compose.yml](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/docker-compose.yml), [.env](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/.env) | 9-service Docker stack + configuration |
| Schemas | [clickstream_event.avsc](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/schemas/clickstream_event.avsc), [transaction_event.avsc](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/schemas/transaction_event.avsc) | Avro schema definitions |
| Generator | [generator.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/generator/generator.py), [clickstream_generator.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/generator/clickstream_generator.py), [transaction_generator.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/generator/transaction_generator.py) | Realistic event production with anomaly injection |
| Processor | [processor.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/processor/processor.py), [watermark.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/processor/watermark.py), [clickstream_processor.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/processor/clickstream_processor.py), [transaction_processor.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/processor/transaction_processor.py), [dlq_handler.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/processor/dlq_handler.py), sinks | Stream processing, anomaly detection, DLQ |
| Dashboard | [app.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/dashboard/app.py), 3 pages | Streamlit live dashboard with Plotly charts |
| Tests | 3 test files | 44 unit tests covering all core logic |

---

## Key Design Decisions

### 1. Python-Native Stream Processing (vs. Flink JVM)
Used `confluent-kafka` Python bindings instead of a full Apache Flink cluster. This keeps the codebase 100% Python while implementing all the same patterns:
- **Tumbling windows** (fixed-size, non-overlapping) for bot detection
- **Sliding windows** (overlapping) for velocity fraud detection
- **Watermarks** (bounded-out-of-orderness) for event-time ordering
- **Side-output DLQ pattern** via a separate Kafka topic

### 2. Welford's Online Algorithm for Z-Score
Used Welford's algorithm in [transaction_processor.py](file:///c:/Users/balar/OneDrive/Desktop/streaming%20anomaly%20data%20pipeline/processor/transaction_processor.py#L68-L105) for running mean/std calculation. This requires O(1) memory per user (no need to store historical values) and is numerically stable.

### 3. Dual-Sink Architecture
Every event flows through two sinks:
- **MinIO (Parquet)** — All raw events for historical analysis (cold storage)
- **MongoDB** — Only anomalies for real-time dashboard (hot storage)

### 4. Session State Bug Fix
Discovered during testing that `UserSession.is_done` was calling `random.randint(5, 20)` on every access, making the termination condition non-deterministic. Fixed by storing `max_pages` at session init time.

---

## Testing Results

```
44 passed in 0.25s
```

Test coverage includes:
- **7 DLQ tests** — Error routing, base64 encoding, metadata enrichment
- **17 Generator tests** — Schema compliance, enum validation, anomaly injection
- **20 Processor tests** — Watermarks, tumbling/sliding windows, Z-score, session anomalies

---

## How to Run

```bash
cd "streaming anomaly data pipeline"
docker-compose up -d --build
```

Then open:
- **Dashboard**: http://localhost:8501
- **MinIO Console**: http://localhost:9001 (minioadmin / minioadmin123)
- **Schema Registry**: http://localhost:8081/subjects

> [!NOTE]
> First startup takes 2-5 minutes as Docker pulls images and builds containers.
> Anomalies should start appearing on the dashboard within 30-60 seconds of full startup.
