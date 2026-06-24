"""
Unit Tests for DLQ Handler
=============================
Tests malformed event routing and error metadata enrichment.
"""

import sys
import os
import json
import base64
import unittest
from unittest.mock import MagicMock, call

# Mock confluent_kafka before importing dlq_handler (it's only in Docker)
sys.modules.setdefault("confluent_kafka", MagicMock())
sys.modules.setdefault("confluent_kafka.serialization", MagicMock())

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "processor"))

from dlq_handler import DLQHandler


class TestDLQHandler(unittest.TestCase):
    """Test the Dead Letter Queue handler."""

    def setUp(self):
        self.mock_producer = MagicMock()
        self.dlq = DLQHandler(self.mock_producer)

    def test_deserialization_error_routed(self):
        """Deserialization errors should be routed to DLQ topic."""
        raw_payload = b"invalid avro bytes"
        self.dlq.handle_deserialization_error(
            raw_value=raw_payload,
            source_topic="clickstream-events",
            partition=0,
            offset=42,
            error=ValueError("Not valid Avro"),
        )

        # Verify producer.produce was called
        self.mock_producer.produce.assert_called_once()
        call_args = self.mock_producer.produce.call_args

        self.assertEqual(call_args.kwargs["topic"], "dead-letter-queue")

        # Verify DLQ event contents
        dlq_event = json.loads(call_args.kwargs["value"])
        self.assertEqual(dlq_event["error_type"], "DESERIALIZATION_ERROR")
        self.assertEqual(dlq_event["source_topic"], "clickstream-events")
        self.assertEqual(dlq_event["source_partition"], 0)
        self.assertEqual(dlq_event["source_offset"], 42)
        self.assertIn("Not valid Avro", dlq_event["error_message"])

    def test_validation_error_routed(self):
        """Validation errors should be routed to DLQ topic."""
        event = {"user_id": None, "timestamp": -1}
        self.dlq.handle_validation_error(
            event=event,
            source_topic="transaction-events",
            partition=1,
            offset=99,
            error="Missing required field: user_id",
        )

        self.mock_producer.produce.assert_called_once()
        call_args = self.mock_producer.produce.call_args

        dlq_event = json.loads(call_args.kwargs["value"])
        self.assertEqual(dlq_event["error_type"], "VALIDATION_ERROR")
        self.assertEqual(dlq_event["source_topic"], "transaction-events")

    def test_processing_error_routed(self):
        """Processing errors should be routed to DLQ topic."""
        event = {"user_id": "USER-001", "amount": "not_a_number"}
        self.dlq.handle_processing_error(
            event=event,
            source_topic="transaction-events",
            partition=2,
            offset=150,
            error=TypeError("expected float, got str"),
        )

        self.mock_producer.produce.assert_called_once()
        dlq_event = json.loads(
            self.mock_producer.produce.call_args.kwargs["value"]
        )
        self.assertEqual(dlq_event["error_type"], "PROCESSING_ERROR")

    def test_original_payload_base64_encoded(self):
        """Original payload should be base64 encoded in DLQ event."""
        raw_payload = b'{"broken": true}'
        self.dlq.handle_deserialization_error(
            raw_value=raw_payload,
            source_topic="test-topic",
            partition=0,
            offset=0,
            error=ValueError("test error"),
        )

        dlq_event = json.loads(
            self.mock_producer.produce.call_args.kwargs["value"]
        )
        decoded = base64.b64decode(dlq_event["original_payload_b64"])
        self.assertEqual(decoded, raw_payload)

    def test_stats_tracking(self):
        """Stats should accurately track DLQ events by type."""
        self.dlq.handle_deserialization_error(
            b"data", "t", 0, 0, ValueError("e1")
        )
        self.dlq.handle_validation_error(
            {}, "t", 0, 1, "e2"
        )
        self.dlq.handle_validation_error(
            {}, "t", 0, 2, "e3"
        )
        self.dlq.handle_processing_error(
            {}, "t", 0, 3, RuntimeError("e4")
        )

        stats = self.dlq.stats
        self.assertEqual(stats["total_dlq_events"], 4)
        self.assertEqual(stats["error_type_breakdown"]["DESERIALIZATION_ERROR"], 1)
        self.assertEqual(stats["error_type_breakdown"]["VALIDATION_ERROR"], 2)
        self.assertEqual(stats["error_type_breakdown"]["PROCESSING_ERROR"], 1)

    def test_dlq_key_format(self):
        """DLQ message key should encode source topic-partition-offset."""
        self.dlq.handle_deserialization_error(
            b"data", "my-topic", 3, 42, ValueError("err")
        )

        key = self.mock_producer.produce.call_args.kwargs["key"]
        self.assertEqual(key, b"my-topic-3-42")

    def test_processing_timestamp_present(self):
        """DLQ events should include a processing timestamp."""
        self.dlq.handle_deserialization_error(
            b"data", "t", 0, 0, ValueError("err")
        )

        dlq_event = json.loads(
            self.mock_producer.produce.call_args.kwargs["value"]
        )
        self.assertIn("processing_timestamp", dlq_event)
        self.assertIn("pipeline_component", dlq_event)
        self.assertEqual(dlq_event["pipeline_component"], "stream-processor")


if __name__ == "__main__":
    unittest.main()
