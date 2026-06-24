"""
Dead Letter Queue Handler
==========================
Catches deserialization errors, validation failures, and malformed payloads.
Routes them to a dedicated DLQ Kafka topic with enriched error metadata.
"""

import os
import json
import base64
import logging
from datetime import datetime, timezone
from threading import Lock

from confluent_kafka import Producer
from confluent_kafka.serialization import StringSerializer

logger = logging.getLogger("processor.dlq")

DLQ_TOPIC = os.getenv("DLQ_TOPIC", "dead-letter-queue")


class DLQHandler:
    """
    Dead Letter Queue handler that catches and routes malformed/failed events
    to a dedicated Kafka topic with enriched error metadata.
    """

    def __init__(self, producer: Producer):
        self.producer = producer
        self.string_serializer = StringSerializer("utf_8")
        self._lock = Lock()

        # Metrics
        self._total_dlq_events = 0
        self._error_counts: dict[str, int] = {}

    def handle_deserialization_error(
        self,
        raw_value: bytes,
        source_topic: str,
        partition: int,
        offset: int,
        error: Exception,
    ):
        """Handle a message that failed Avro deserialization."""
        self._route_to_dlq(
            raw_payload=raw_value,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            error_type="DESERIALIZATION_ERROR",
            error_message=str(error),
        )

    def handle_validation_error(
        self,
        event: dict,
        source_topic: str,
        partition: int,
        offset: int,
        error: str,
    ):
        """Handle an event that passes deserialization but fails validation."""
        raw_payload = json.dumps(event).encode("utf-8")
        self._route_to_dlq(
            raw_payload=raw_payload,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            error_type="VALIDATION_ERROR",
            error_message=error,
        )

    def handle_processing_error(
        self,
        event: dict,
        source_topic: str,
        partition: int,
        offset: int,
        error: Exception,
    ):
        """Handle an event that fails during processing (e.g., unexpected runtime error)."""
        raw_payload = json.dumps(event).encode("utf-8")
        self._route_to_dlq(
            raw_payload=raw_payload,
            source_topic=source_topic,
            partition=partition,
            offset=offset,
            error_type="PROCESSING_ERROR",
            error_message=str(error),
        )

    def _route_to_dlq(
        self,
        raw_payload: bytes,
        source_topic: str,
        partition: int,
        offset: int,
        error_type: str,
        error_message: str,
    ):
        """
        Route a failed event to the DLQ topic with enriched metadata.
        The DLQ message contains the original payload (base64 encoded),
        error details, and source information for debugging.
        """
        with self._lock:
            self._total_dlq_events += 1
            self._error_counts[error_type] = (
                self._error_counts.get(error_type, 0) + 1
            )

        dlq_event = {
            "original_payload_b64": base64.b64encode(raw_payload).decode("utf-8")
            if raw_payload
            else None,
            "source_topic": source_topic,
            "source_partition": partition,
            "source_offset": offset,
            "error_type": error_type,
            "error_message": error_message,
            "processing_timestamp": datetime.now(timezone.utc).isoformat(),
            "pipeline_component": "stream-processor",
        }

        try:
            dlq_json = json.dumps(dlq_event).encode("utf-8")
            self.producer.produce(
                topic=DLQ_TOPIC,
                key=f"{source_topic}-{partition}-{offset}".encode("utf-8"),
                value=dlq_json,
                on_delivery=self._delivery_callback,
            )
            self.producer.poll(0)

            logger.warning(
                f"DLQ event routed | type={error_type} "
                f"source={source_topic}[{partition}]@{offset} "
                f"error={error_message[:100]}"
            )
        except Exception as e:
            logger.error(f"Failed to produce DLQ event: {e}")

    def _delivery_callback(self, err, msg):
        if err:
            logger.error(f"DLQ delivery failed: {err}")

    @property
    def stats(self) -> dict:
        with self._lock:
            return {
                "total_dlq_events": self._total_dlq_events,
                "error_type_breakdown": dict(self._error_counts),
            }
