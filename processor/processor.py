"""
Stream Processor Service — Main Entrypoint
=============================================
Consumes events from Kafka topics, applies watermark-based ordering,
runs anomaly detection through windowed aggregations, and routes results
to MongoDB (anomalies) and MinIO/S3 (raw data in Parquet).
Malformed events are routed to the Dead Letter Queue.
"""

import os
import sys
import json
import time
import signal
import socket
import logging
import threading
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

from watermark import WatermarkTracker
from clickstream_processor import ClickstreamProcessor
from transaction_processor import TransactionProcessor
from dlq_handler import DLQHandler
from sinks.mongo_sink import MongoSink
from sinks.parquet_sink import ParquetSink

# ── Logging ──────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("processor")

# ── Configuration ────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
CLICKSTREAM_TOPIC = os.getenv("CLICKSTREAM_TOPIC", "clickstream-events")
TRANSACTION_TOPIC = os.getenv("TRANSACTION_TOPIC", "transaction-events")
CONSUMER_GROUP = os.getenv("PROCESSOR_CONSUMER_GROUP", "anomaly-detector")
WATERMARK_LATENESS_SEC = int(os.getenv("PROCESSOR_WATERMARK_LATENESS_SEC", "10"))

# ── Globals ──────────────────────────────────────────────────
running = True


def signal_handler(signum, frame):
    global running
    logger.info(f"Received signal {signum}, shutting down gracefully...")
    running = False


signal.signal(signal.SIGTERM, signal_handler)
signal.signal(signal.SIGINT, signal_handler)


def wait_for_services():
    """Wait for Kafka and Schema Registry to be available."""
    services = [
        ("kafka", 29092, "Kafka"),
        ("schema-registry", 8081, "Schema Registry"),
        ("mongodb", 27017, "MongoDB"),
        ("minio", 9000, "MinIO"),
    ]

    for host, port, name in services:
        retries = 0
        max_retries = 30
        while retries < max_retries:
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5)
                sock.connect((host, port))
                sock.close()
                logger.info(f"✓ {name} is available at {host}:{port}")
                break
            except (socket.error, socket.timeout):
                retries += 1
                logger.info(f"Waiting for {name} ({retries}/{max_retries})...")
                time.sleep(2)
        else:
            logger.error(f"✗ {name} not available after {max_retries} retries")
            sys.exit(1)


def load_avro_schema(schema_path: str) -> str:
    """Load an Avro schema from file."""
    with open(schema_path, "r") as f:
        return f.read()


def dict_from_event(event_dict, ctx):
    """Identity function for Avro deserialization (returns dict as-is)."""
    return event_dict


def validate_clickstream_event(event: dict) -> str | None:
    """
    Validate a clickstream event. Returns error message or None if valid.
    """
    required_fields = ["event_id", "user_id", "session_id", "event_type", "timestamp"]
    for field in required_fields:
        if field not in event or event[field] is None:
            return f"Missing required field: {field}"

    if not isinstance(event.get("timestamp"), (int, float)):
        return f"Invalid timestamp type: {type(event.get('timestamp'))}"

    if event.get("timestamp", 0) <= 0:
        return f"Invalid timestamp value: {event.get('timestamp')}"

    return None


def validate_transaction_event(event: dict) -> str | None:
    """
    Validate a transaction event. Returns error message or None if valid.
    """
    required_fields = [
        "transaction_id", "user_id", "amount", "timestamp"
    ]
    for field in required_fields:
        if field not in event or event[field] is None:
            return f"Missing required field: {field}"

    if not isinstance(event.get("amount"), (int, float)):
        return f"Invalid amount type: {type(event.get('amount'))}"

    if event.get("amount", 0) < 0:
        return f"Negative amount: {event.get('amount')}"

    if not isinstance(event.get("timestamp"), (int, float)):
        return f"Invalid timestamp type: {type(event.get('timestamp'))}"

    return None


def metrics_reporter(
    watermark_tracker: WatermarkTracker,
    clickstream_proc: ClickstreamProcessor,
    transaction_proc: TransactionProcessor,
    dlq_handler: DLQHandler,
    mongo_sink: MongoSink,
    parquet_sink: ParquetSink,
):
    """Periodically report metrics to MongoDB and logs."""
    global running

    while running:
        time.sleep(30)
        if not running:
            break

        try:
            wm_stats = watermark_tracker.stats
            cs_stats = clickstream_proc.stats
            tx_stats = transaction_proc.stats
            dlq_stats = dlq_handler.stats
            mongo_stats = mongo_sink.stats
            pq_stats = parquet_sink.stats

            logger.info(
                f"📊 Processor Stats | "
                f"Watermark: {wm_stats['on_time_events']} on-time, "
                f"{wm_stats['late_events']} late ({wm_stats['late_percentage']}%) | "
                f"Clickstream: {cs_stats['events_processed']} events, "
                f"{cs_stats['anomalies_detected']} anomalies | "
                f"Transactions: {tx_stats['events_processed']} events, "
                f"{tx_stats['anomalies_detected']} anomalies | "
                f"DLQ: {dlq_stats['total_dlq_events']} events | "
                f"MongoDB: {mongo_stats['total_writes']} writes | "
                f"Parquet: {pq_stats['total_files_written']} files, "
                f"{pq_stats['total_events_written']} events"
            )

            # Write metrics to MongoDB
            mongo_sink.write_metric(
                "events_per_second",
                (cs_stats["events_processed"] + tx_stats["events_processed"]) / 30,
                {
                    "clickstream": cs_stats["events_processed"],
                    "transactions": tx_stats["events_processed"],
                },
            )
            mongo_sink.write_metric(
                "anomalies_detected",
                cs_stats["anomalies_detected"] + tx_stats["anomalies_detected"],
                {
                    "clickstream": cs_stats["anomalies_detected"],
                    "transactions": tx_stats["anomalies_detected"],
                },
            )
            mongo_sink.write_metric(
                "dlq_events", dlq_stats["total_dlq_events"], dlq_stats
            )
            mongo_sink.write_metric(
                "late_events",
                wm_stats["late_events"],
                {"percentage": wm_stats["late_percentage"]},
            )
            mongo_sink.flush()

        except Exception as e:
            logger.error(f"Metrics reporter error: {e}")


def watermark_advancer(
    watermark_tracker: WatermarkTracker,
    clickstream_proc: ClickstreamProcessor,
    mongo_sink: MongoSink,
    parquet_sink: ParquetSink,
):
    """Periodically advance watermarks and flush sinks."""
    global running

    while running:
        time.sleep(1)
        if not running:
            break

        try:
            watermark_tracker.advance_watermarks()

            # Evaluate expired windows
            for partition_key, wm in watermark_tracker.stats["watermarks"].items():
                window_anomalies = clickstream_proc.evaluate_windows(wm)
                if window_anomalies:
                    mongo_sink.write_anomalies_batch(window_anomalies)

            # Time-based Parquet flush
            parquet_sink.check_time_flush()

        except Exception as e:
            logger.error(f"Watermark advancer error: {e}")


def main():
    global running

    logger.info("=" * 60)
    logger.info("  Real-Time Stream Processor Starting")
    logger.info("=" * 60)
    logger.info(f"  Kafka:           {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"  Schema Registry: {SCHEMA_REGISTRY_URL}")
    logger.info(f"  Topics:          {CLICKSTREAM_TOPIC}, {TRANSACTION_TOPIC}")
    logger.info(f"  Consumer Group:  {CONSUMER_GROUP}")
    logger.info(f"  Watermark Lag:   {WATERMARK_LATENESS_SEC}s")
    logger.info("=" * 60)

    # Wait for infrastructure
    wait_for_services()

    # Initialize Schema Registry
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

    # Load and create Avro deserializers
    clickstream_schema_str = load_avro_schema("/app/schemas/clickstream_event.avsc")
    transaction_schema_str = load_avro_schema("/app/schemas/transaction_event.avsc")

    clickstream_deserializer = AvroDeserializer(
        schema_registry_client,
        clickstream_schema_str,
        from_dict=dict_from_event,
    )

    transaction_deserializer = AvroDeserializer(
        schema_registry_client,
        transaction_schema_str,
        from_dict=dict_from_event,
    )

    # Create Kafka consumer
    consumer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 5000,
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 30000,
        "fetch.min.bytes": 1,
        "fetch.wait.max.ms": 500,
    }
    consumer = Consumer(consumer_conf)

    # Create Kafka producer (for DLQ)
    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "processor-dlq-producer",
        "acks": "all",
    }
    producer = Producer(producer_conf)

    # Initialize components
    watermark_tracker = WatermarkTracker(allowed_lateness_sec=WATERMARK_LATENESS_SEC)
    clickstream_proc = ClickstreamProcessor()
    transaction_proc = TransactionProcessor()
    dlq_handler = DLQHandler(producer)
    mongo_sink = MongoSink()
    parquet_sink = ParquetSink()

    # Subscribe to topics
    consumer.subscribe([CLICKSTREAM_TOPIC, TRANSACTION_TOPIC])
    logger.info(f"Subscribed to topics: {CLICKSTREAM_TOPIC}, {TRANSACTION_TOPIC}")

    # Start background threads
    threads = [
        threading.Thread(
            target=metrics_reporter,
            args=(
                watermark_tracker,
                clickstream_proc,
                transaction_proc,
                dlq_handler,
                mongo_sink,
                parquet_sink,
            ),
            daemon=True,
            name="metrics-reporter",
        ),
        threading.Thread(
            target=watermark_advancer,
            args=(watermark_tracker, clickstream_proc, mongo_sink, parquet_sink),
            daemon=True,
            name="watermark-advancer",
        ),
    ]

    for t in threads:
        t.start()

    # ── Main Processing Loop ─────────────────────────────────
    events_since_log = 0
    last_log_time = time.time()

    try:
        while running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(
                        f"End of partition: {msg.topic()}[{msg.partition()}]"
                    )
                else:
                    logger.error(f"Consumer error: {msg.error()}")
                continue

            topic = msg.topic()
            partition = msg.partition()
            offset = msg.offset()
            raw_value = msg.value()

            try:
                # ── Deserialize ──────────────────────────────
                if topic == CLICKSTREAM_TOPIC:
                    try:
                        event = clickstream_deserializer(
                            raw_value,
                            SerializationContext(topic, MessageField.VALUE),
                        )
                    except Exception as e:
                        dlq_handler.handle_deserialization_error(
                            raw_value, topic, partition, offset, e
                        )
                        continue

                    # ── Validate ─────────────────────────────
                    validation_error = validate_clickstream_event(event)
                    if validation_error:
                        dlq_handler.handle_validation_error(
                            event, topic, partition, offset, validation_error
                        )
                        continue

                    # ── Watermark Check ──────────────────────
                    partition_key = f"{topic}-{partition}"
                    event_ts = event.get("timestamp", 0)

                    if not watermark_tracker.process_event(partition_key, event_ts):
                        continue  # Late event, dropped

                    # ── Process ──────────────────────────────
                    anomalies = clickstream_proc.process_event(event)

                    # ── Sink: Raw event to Parquet ───────────
                    parquet_sink.write_clickstream_event(event)

                    # ── Sink: Anomalies to MongoDB ───────────
                    if anomalies:
                        mongo_sink.write_anomalies_batch(anomalies)
                        for a in anomalies:
                            logger.info(
                                f"🚨 ANOMALY [{a['severity']}] {a['anomaly_type']}: "
                                f"{a['description']}"
                            )

                elif topic == TRANSACTION_TOPIC:
                    try:
                        event = transaction_deserializer(
                            raw_value,
                            SerializationContext(topic, MessageField.VALUE),
                        )
                    except Exception as e:
                        dlq_handler.handle_deserialization_error(
                            raw_value, topic, partition, offset, e
                        )
                        continue

                    # ── Validate ─────────────────────────────
                    validation_error = validate_transaction_event(event)
                    if validation_error:
                        dlq_handler.handle_validation_error(
                            event, topic, partition, offset, validation_error
                        )
                        continue

                    # ── Watermark Check ──────────────────────
                    partition_key = f"{topic}-{partition}"
                    event_ts = event.get("timestamp", 0)

                    if not watermark_tracker.process_event(partition_key, event_ts):
                        continue

                    # ── Process ──────────────────────────────
                    anomalies = transaction_proc.process_event(event)

                    # ── Sink: Raw event to Parquet ───────────
                    parquet_sink.write_transaction_event(event)

                    # ── Sink: Anomalies to MongoDB ───────────
                    if anomalies:
                        mongo_sink.write_anomalies_batch(anomalies)
                        for a in anomalies:
                            logger.info(
                                f"🚨 ANOMALY [{a['severity']}] {a['anomaly_type']}: "
                                f"{a['description']}"
                            )

                events_since_log += 1
                if time.time() - last_log_time >= 10:
                    logger.info(
                        f"Processed {events_since_log} events in last 10s "
                        f"({events_since_log / 10:.1f} events/sec)"
                    )
                    events_since_log = 0
                    last_log_time = time.time()

            except Exception as e:
                logger.error(f"Unexpected processing error: {e}", exc_info=True)
                try:
                    event_data = json.loads(raw_value) if raw_value else {}
                except Exception:
                    event_data = {}
                dlq_handler.handle_processing_error(
                    event_data, topic, partition, offset, e
                )

    except KeyboardInterrupt:
        running = False

    # ── Graceful Shutdown ────────────────────────────────────
    logger.info("Shutting down processor...")

    # Flush sinks
    mongo_sink.flush()
    parquet_sink.flush()

    # Close connections
    consumer.close()
    producer.flush(timeout=10)
    mongo_sink.close()
    parquet_sink.close()

    logger.info("Processor shutdown complete.")


if __name__ == "__main__":
    main()
