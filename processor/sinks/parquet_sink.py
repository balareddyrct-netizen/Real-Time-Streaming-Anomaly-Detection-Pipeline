"""
Parquet Sink (MinIO/S3)
========================
Buffered writes of raw events to MinIO in Parquet format,
partitioned by date/hour/event_type for efficient querying.
Uses PyArrow for columnar conversion.
"""

import os
import io
import logging
from datetime import datetime, timezone
from threading import Lock

import pyarrow as pa
import pyarrow.parquet as pq
from minio import Minio

logger = logging.getLogger("processor.sink.parquet")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET = os.getenv("MINIO_BUCKET_NAME", "data-lake")
MINIO_USE_SSL = os.getenv("MINIO_USE_SSL", "false").lower() == "true"
FLUSH_SIZE = int(os.getenv("PROCESSOR_PARQUET_FLUSH_SIZE", "1000"))
FLUSH_INTERVAL_SEC = int(os.getenv("PROCESSOR_PARQUET_FLUSH_INTERVAL_SEC", "30"))

# Arrow schemas for the two event types
CLICKSTREAM_ARROW_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("user_id", pa.string()),
    ("session_id", pa.string()),
    ("event_type", pa.string()),
    ("page_url", pa.string()),
    ("product_id", pa.string()),
    ("product_price", pa.float64()),
    ("search_query", pa.string()),
    ("timestamp", pa.int64()),
    ("user_agent", pa.string()),
    ("ip_address", pa.string()),
    ("geo_country", pa.string()),
    ("device_type", pa.string()),
    ("referrer", pa.string()),
])

TRANSACTION_ARROW_SCHEMA = pa.schema([
    ("transaction_id", pa.string()),
    ("user_id", pa.string()),
    ("amount", pa.float64()),
    ("currency", pa.string()),
    ("merchant_id", pa.string()),
    ("merchant_name", pa.string()),
    ("merchant_category", pa.string()),
    ("card_type", pa.string()),
    ("card_last_four", pa.string()),
    ("timestamp", pa.int64()),
    ("ip_address", pa.string()),
    ("geo_country", pa.string()),
    ("geo_city", pa.string()),
    ("is_international", pa.bool_()),
    ("transaction_type", pa.string()),
    ("status", pa.string()),
])


class ParquetSink:
    """
    Buffered Parquet writer to MinIO (S3-compatible).
    Events are buffered and flushed to Parquet files partitioned by
    date/hour/event_type when the buffer reaches FLUSH_SIZE or
    FLUSH_INTERVAL_SEC has elapsed.
    """

    def __init__(self):
        self.client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            secure=MINIO_USE_SSL,
        )

        self._clickstream_buffer: list[dict] = []
        self._transaction_buffer: list[dict] = []
        self._lock = Lock()
        self._last_flush_time = datetime.now(timezone.utc).timestamp()

        # Stats
        self._total_files_written = 0
        self._total_events_written = 0

        # Ensure bucket exists
        try:
            if not self.client.bucket_exists(MINIO_BUCKET):
                self.client.make_bucket(MINIO_BUCKET)
                logger.info(f"Created MinIO bucket: {MINIO_BUCKET}")
        except Exception as e:
            logger.warning(f"MinIO bucket check failed (may already exist): {e}")

        logger.info(
            f"Parquet sink initialized → {MINIO_ENDPOINT}/{MINIO_BUCKET} "
            f"(flush every {FLUSH_SIZE} events or {FLUSH_INTERVAL_SEC}s)"
        )

    def write_clickstream_event(self, event: dict):
        """Buffer a clickstream event for Parquet writing."""
        with self._lock:
            self._clickstream_buffer.append(self._normalize_event(event))

            if len(self._clickstream_buffer) >= FLUSH_SIZE:
                self._flush_clickstream()

    def write_transaction_event(self, event: dict):
        """Buffer a transaction event for Parquet writing."""
        with self._lock:
            self._transaction_buffer.append(self._normalize_event(event))

            if len(self._transaction_buffer) >= FLUSH_SIZE:
                self._flush_transactions()

    def check_time_flush(self):
        """Check if a time-based flush is needed."""
        now = datetime.now(timezone.utc).timestamp()
        if now - self._last_flush_time >= FLUSH_INTERVAL_SEC:
            self.flush()
            self._last_flush_time = now

    def flush(self):
        """Force flush all buffers."""
        with self._lock:
            self._flush_clickstream()
            self._flush_transactions()

    def _normalize_event(self, event: dict) -> dict:
        """Normalize event values for Arrow compatibility."""
        normalized = {}
        for key, value in event.items():
            if value is None:
                normalized[key] = None
            elif isinstance(value, bool):
                normalized[key] = value
            elif isinstance(value, (int, float, str)):
                normalized[key] = value
            else:
                normalized[key] = str(value)
        return normalized

    def _flush_clickstream(self):
        """Write buffered clickstream events as Parquet to MinIO."""
        if not self._clickstream_buffer:
            return

        batch = list(self._clickstream_buffer)
        self._clickstream_buffer.clear()

        self._write_parquet(batch, "clickstream", CLICKSTREAM_ARROW_SCHEMA)

    def _flush_transactions(self):
        """Write buffered transaction events as Parquet to MinIO."""
        if not self._transaction_buffer:
            return

        batch = list(self._transaction_buffer)
        self._transaction_buffer.clear()

        self._write_parquet(batch, "transactions", TRANSACTION_ARROW_SCHEMA)

    def _write_parquet(self, events: list[dict], event_type: str, schema: pa.Schema):
        """Write a batch of events as a Parquet file to MinIO."""
        try:
            now = datetime.now(timezone.utc)
            partition_path = (
                f"{event_type}/"
                f"date={now.strftime('%Y-%m-%d')}/"
                f"hour={now.strftime('%H')}/"
                f"{event_type}_{now.strftime('%Y%m%d_%H%M%S')}_{len(events)}.parquet"
            )

            # Build Arrow columns from event dicts
            columns = {}
            for field in schema:
                values = []
                for event in events:
                    val = event.get(field.name)
                    values.append(val)
                columns[field.name] = values

            table = pa.table(columns, schema=schema)

            # Write to in-memory buffer
            buffer = io.BytesIO()
            pq.write_table(
                table,
                buffer,
                compression="snappy",
                write_statistics=True,
            )
            buffer.seek(0)

            # Upload to MinIO
            self.client.put_object(
                MINIO_BUCKET,
                partition_path,
                buffer,
                length=buffer.getbuffer().nbytes,
                content_type="application/octet-stream",
            )

            self._total_files_written += 1
            self._total_events_written += len(events)

            logger.info(
                f"Parquet written → {MINIO_BUCKET}/{partition_path} "
                f"({len(events)} events, {buffer.getbuffer().nbytes} bytes)"
            )

        except Exception as e:
            logger.error(f"Failed to write Parquet to MinIO: {e}")
            # Put events back for retry (up to a limit)
            if event_type == "clickstream" and len(self._clickstream_buffer) < FLUSH_SIZE * 5:
                self._clickstream_buffer.extend(events)
            elif event_type == "transactions" and len(self._transaction_buffer) < FLUSH_SIZE * 5:
                self._transaction_buffer.extend(events)

    def close(self):
        """Flush and close."""
        self.flush()
        logger.info(
            f"Parquet sink closed. Files written: {self._total_files_written}, "
            f"events written: {self._total_events_written}"
        )

    @property
    def stats(self) -> dict:
        return {
            "total_files_written": self._total_files_written,
            "total_events_written": self._total_events_written,
            "clickstream_buffer_size": len(self._clickstream_buffer),
            "transaction_buffer_size": len(self._transaction_buffer),
        }
