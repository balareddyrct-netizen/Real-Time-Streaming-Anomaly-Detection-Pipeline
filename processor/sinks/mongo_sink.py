"""
MongoDB Sink
==============
Batched writes of anomaly events to MongoDB for dashboard consumption.
"""

import os
import logging
from datetime import datetime, timezone
from threading import Lock
from pymongo import MongoClient, UpdateOne
from pymongo.errors import BulkWriteError, ConnectionFailure

logger = logging.getLogger("processor.sink.mongo")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://admin:pipeline_secret_2024@mongodb:27017/pipeline?authSource=admin")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "pipeline")
BATCH_SIZE = int(os.getenv("PROCESSOR_MONGO_BATCH_SIZE", "50"))


class MongoSink:
    """
    Batched MongoDB writer for anomaly events and pipeline metrics.
    Uses bulk operations for efficiency and handles connection failures gracefully.
    """

    def __init__(self):
        self.client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        self.db = self.client[MONGO_DATABASE]
        self.anomalies_collection = self.db["anomalies"]
        self.metrics_collection = self.db["metrics"]
        self.dlq_collection = self.db["dlq_events"]

        self._anomaly_buffer: list[dict] = []
        self._metrics_buffer: list[dict] = []
        self._lock = Lock()

        # Stats
        self._total_writes = 0
        self._total_errors = 0

        logger.info(f"MongoDB sink initialized → {MONGO_DATABASE}")

    def write_anomaly(self, anomaly: dict):
        """Buffer an anomaly for batched writing."""
        with self._lock:
            self._anomaly_buffer.append(anomaly)

            if len(self._anomaly_buffer) >= BATCH_SIZE:
                self._flush_anomalies()

    def write_anomalies_batch(self, anomalies: list[dict]):
        """Write a batch of anomalies directly."""
        with self._lock:
            self._anomaly_buffer.extend(anomalies)

            if len(self._anomaly_buffer) >= BATCH_SIZE:
                self._flush_anomalies()

    def write_metric(self, metric_name: str, value: float, metadata: dict = None):
        """Write a pipeline metric."""
        metric = {
            "metric_name": metric_name,
            "value": value,
            "timestamp": datetime.now(timezone.utc),
            "metadata": metadata or {},
        }
        with self._lock:
            self._metrics_buffer.append(metric)

            if len(self._metrics_buffer) >= BATCH_SIZE:
                self._flush_metrics()

    def write_dlq_event(self, dlq_event: dict):
        """Write a DLQ event to the dlq_events collection."""
        try:
            dlq_event["received_at"] = datetime.now(timezone.utc)
            self.dlq_collection.insert_one(dlq_event)
        except Exception as e:
            logger.error(f"Failed to write DLQ event to MongoDB: {e}")

    def flush(self):
        """Force flush all buffers."""
        with self._lock:
            self._flush_anomalies()
            self._flush_metrics()

    def _flush_anomalies(self):
        """Write buffered anomalies to MongoDB."""
        if not self._anomaly_buffer:
            return

        batch = list(self._anomaly_buffer)
        self._anomaly_buffer.clear()

        try:
            result = self.anomalies_collection.insert_many(batch, ordered=False)
            self._total_writes += len(result.inserted_ids)
            logger.debug(f"Wrote {len(result.inserted_ids)} anomalies to MongoDB")
        except BulkWriteError as e:
            written = e.details.get("nInserted", 0)
            self._total_writes += written
            self._total_errors += len(batch) - written
            logger.error(f"Bulk write error: {written}/{len(batch)} written. {e.details}")
        except ConnectionFailure as e:
            self._total_errors += len(batch)
            logger.error(f"MongoDB connection failure: {e}. {len(batch)} anomalies lost.")
            # Put back in buffer for retry (up to a limit)
            if len(self._anomaly_buffer) < BATCH_SIZE * 10:
                self._anomaly_buffer.extend(batch)
        except Exception as e:
            self._total_errors += len(batch)
            logger.error(f"MongoDB write error: {e}")

    def _flush_metrics(self):
        """Write buffered metrics to MongoDB."""
        if not self._metrics_buffer:
            return

        batch = list(self._metrics_buffer)
        self._metrics_buffer.clear()

        try:
            self.metrics_collection.insert_many(batch, ordered=False)
        except Exception as e:
            logger.error(f"Failed to write metrics: {e}")

    def close(self):
        """Flush and close the MongoDB connection."""
        self.flush()
        self.client.close()
        logger.info(
            f"MongoDB sink closed. Total writes: {self._total_writes}, "
            f"errors: {self._total_errors}"
        )

    @property
    def stats(self) -> dict:
        return {
            "total_writes": self._total_writes,
            "total_errors": self._total_errors,
            "buffer_size": len(self._anomaly_buffer),
        }
