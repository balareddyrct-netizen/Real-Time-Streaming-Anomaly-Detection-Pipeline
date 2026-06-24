"""
Data Generator Service — Main Entrypoint
==========================================
Produces realistic clickstream and transaction events to Kafka topics
using Avro serialization with Schema Registry. Intentionally injects
~2% malformed events to exercise the Dead Letter Queue.
"""

import json
import os
import sys
import time
import signal
import logging
import random
import threading
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
    StringSerializer,
)
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

from clickstream_generator import ClickstreamGenerator
from transaction_generator import TransactionGenerator

# ── Logging ──────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("generator")

# ── Configuration ────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
CLICKSTREAM_TOPIC = os.getenv("CLICKSTREAM_TOPIC", "clickstream-events")
TRANSACTION_TOPIC = os.getenv("TRANSACTION_TOPIC", "transaction-events")

CLICKSTREAM_RATE = int(os.getenv("GENERATOR_CLICKSTREAM_RATE", "10"))
TRANSACTION_RATE = int(os.getenv("GENERATOR_TRANSACTION_RATE", "5"))
NUM_USERS = int(os.getenv("GENERATOR_NUM_USERS", "100"))
MALFORMED_RATE = float(os.getenv("GENERATOR_MALFORMED_RATE", "0.02"))
ANOMALY_RATE = float(os.getenv("GENERATOR_ANOMALY_INJECTION_RATE", "0.05"))

# ── Globals ──────────────────────────────────────────────────
running = True


def signal_handler(signum, frame):
    global running
    logger.info(f"Received signal {signum}, shutting down gracefully...")
    running = False


signal.signal(signal.SIGTERM, signal_handler)
signal.signal(signal.SIGINT, signal_handler)


def load_avro_schema(schema_path: str) -> str:
    """Load an Avro schema from file."""
    with open(schema_path, "r") as f:
        return f.read()


def delivery_callback(err, msg):
    """Kafka producer delivery callback."""
    if err:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.debug(
            f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}"
        )


def create_malformed_event(event_type: str) -> dict:
    """
    Create an intentionally malformed event to test DLQ handling.
    Corrupts the event in ways that should trigger deserialization errors.
    """
    malformation = random.choice([
        "missing_required_field",
        "wrong_type",
        "invalid_enum",
        "corrupt_timestamp",
    ])

    if event_type == "clickstream":
        base = {
            "event_id": "MALFORMED-" + str(random.randint(1000, 9999)),
            "user_id": "MALFORMED-USER",
            "session_id": "MALFORMED-SESSION",
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
        }
    else:
        base = {
            "transaction_id": "MALFORMED-" + str(random.randint(1000, 9999)),
            "user_id": "MALFORMED-USER",
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
        }

    if malformation == "missing_required_field":
        # Remove a required field — will fail Avro serialization
        pass  # base already missing many required fields
    elif malformation == "wrong_type":
        base["timestamp"] = "not-a-timestamp"
    elif malformation == "invalid_enum":
        if event_type == "clickstream":
            base["event_type"] = "INVALID_EVENT_TYPE"
        else:
            base["card_type"] = "INVALID_CARD"
    elif malformation == "corrupt_timestamp":
        base["timestamp"] = -1

    return base


def wait_for_services():
    """Wait for Kafka and Schema Registry to be available."""
    import socket

    services = [
        ("kafka", 29092, "Kafka"),
        ("schema-registry", 8081, "Schema Registry"),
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
                logger.info(
                    f"Waiting for {name} ({retries}/{max_retries})..."
                )
                time.sleep(2)
        else:
            logger.error(f"✗ {name} not available after {max_retries} retries")
            sys.exit(1)


def run_clickstream_producer(
    producer: Producer,
    serializer: AvroSerializer,
    string_serializer: StringSerializer,
    generator: ClickstreamGenerator,
):
    """Produce clickstream events at the configured rate."""
    global running
    interval = 1.0 / max(CLICKSTREAM_RATE, 1)
    logger.info(
        f"Starting clickstream producer: {CLICKSTREAM_RATE} events/sec → {CLICKSTREAM_TOPIC}"
    )

    while running:
        try:
            # Decide: normal event or malformed
            if random.random() < MALFORMED_RATE:
                # Send malformed as raw bytes to trigger deserialization errors
                malformed = create_malformed_event("clickstream")
                raw_bytes = json.dumps(malformed).encode("utf-8")
                producer.produce(
                    topic=CLICKSTREAM_TOPIC,
                    key=string_serializer(
                        malformed.get("user_id", "UNKNOWN"),
                        SerializationContext(CLICKSTREAM_TOPIC, MessageField.KEY),
                    ),
                    value=raw_bytes,
                    on_delivery=delivery_callback,
                )
                logger.debug(f"Produced MALFORMED clickstream event")
            else:
                event = generator.generate_event()
                serializer_ctx = SerializationContext(
                    CLICKSTREAM_TOPIC, MessageField.VALUE
                )
                producer.produce(
                    topic=CLICKSTREAM_TOPIC,
                    key=string_serializer(
                        event["user_id"],
                        SerializationContext(CLICKSTREAM_TOPIC, MessageField.KEY),
                    ),
                    value=serializer(event, serializer_ctx),
                    on_delivery=delivery_callback,
                )

            producer.poll(0)
            time.sleep(interval)

        except BufferError:
            logger.warning("Producer buffer full, waiting...")
            producer.poll(1)
        except Exception as e:
            logger.error(f"Clickstream producer error: {e}")
            time.sleep(1)

    logger.info(f"Clickstream producer stopped. Stats: {generator.stats}")


def run_transaction_producer(
    producer: Producer,
    serializer: AvroSerializer,
    string_serializer: StringSerializer,
    generator: TransactionGenerator,
):
    """Produce transaction events at the configured rate."""
    global running
    interval = 1.0 / max(TRANSACTION_RATE, 1)
    logger.info(
        f"Starting transaction producer: {TRANSACTION_RATE} events/sec → {TRANSACTION_TOPIC}"
    )

    while running:
        try:
            if random.random() < MALFORMED_RATE:
                malformed = create_malformed_event("transaction")
                raw_bytes = json.dumps(malformed).encode("utf-8")
                producer.produce(
                    topic=TRANSACTION_TOPIC,
                    key=string_serializer(
                        malformed.get("user_id", "UNKNOWN"),
                        SerializationContext(TRANSACTION_TOPIC, MessageField.KEY),
                    ),
                    value=raw_bytes,
                    on_delivery=delivery_callback,
                )
                logger.debug(f"Produced MALFORMED transaction event")
            else:
                event = generator.generate_event()
                serializer_ctx = SerializationContext(
                    TRANSACTION_TOPIC, MessageField.VALUE
                )
                producer.produce(
                    topic=TRANSACTION_TOPIC,
                    key=string_serializer(
                        event["user_id"],
                        SerializationContext(TRANSACTION_TOPIC, MessageField.KEY),
                    ),
                    value=serializer(event, serializer_ctx),
                    on_delivery=delivery_callback,
                )

            producer.poll(0)
            time.sleep(interval)

        except BufferError:
            logger.warning("Producer buffer full, waiting...")
            producer.poll(1)
        except Exception as e:
            logger.error(f"Transaction producer error: {e}")
            time.sleep(1)

    logger.info(f"Transaction producer stopped. Stats: {generator.stats}")


def log_stats(
    clickstream_gen: ClickstreamGenerator, transaction_gen: TransactionGenerator
):
    """Periodically log generator statistics."""
    global running
    while running:
        time.sleep(30)
        if running:
            cs = clickstream_gen.stats
            tx = transaction_gen.stats
            logger.info(
                f"📊 Generator Stats | "
                f"Clickstream: {cs['total_events']} total, {cs['anomaly_events']} anomalies, "
                f"{cs['active_sessions']} sessions | "
                f"Transactions: {tx['total_events']} total, {tx['anomaly_events']} anomalies"
            )


def event_to_dict(event: dict, ctx) -> dict:
    """Convert event dict for Avro serialization (identity function)."""
    return event


def main():
    global running

    logger.info("=" * 60)
    logger.info("  Real-Time Data Generator Starting")
    logger.info("=" * 60)
    logger.info(f"  Kafka:           {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"  Schema Registry: {SCHEMA_REGISTRY_URL}")
    logger.info(f"  Clickstream:     {CLICKSTREAM_RATE} events/sec → {CLICKSTREAM_TOPIC}")
    logger.info(f"  Transactions:    {TRANSACTION_RATE} events/sec → {TRANSACTION_TOPIC}")
    logger.info(f"  Users:           {NUM_USERS}")
    logger.info(f"  Malformed rate:  {MALFORMED_RATE:.1%}")
    logger.info(f"  Anomaly rate:    {ANOMALY_RATE:.1%}")
    logger.info("=" * 60)

    # Wait for infrastructure
    wait_for_services()

    # Initialize Schema Registry client
    schema_registry_conf = {"url": SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    # Load Avro schemas
    clickstream_schema_str = load_avro_schema("/app/schemas/clickstream_event.avsc")
    transaction_schema_str = load_avro_schema("/app/schemas/transaction_event.avsc")

    # Create Avro serializers
    clickstream_serializer = AvroSerializer(
        schema_registry_client,
        clickstream_schema_str,
        to_dict=event_to_dict,
        conf={"auto.register.schemas": True},
    )

    transaction_serializer = AvroSerializer(
        schema_registry_client,
        transaction_schema_str,
        to_dict=event_to_dict,
        conf={"auto.register.schemas": True},
    )

    string_serializer = StringSerializer("utf_8")

    # Create Kafka producer
    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "data-generator",
        "acks": "all",
        "retries": 3,
        "retry.backoff.ms": 500,
        "queue.buffering.max.messages": 100000,
        "queue.buffering.max.kbytes": 1048576,
        "batch.num.messages": 500,
        "linger.ms": 50,
        "compression.type": "snappy",
    }
    producer = Producer(producer_conf)

    # Create generators
    clickstream_gen = ClickstreamGenerator(
        num_users=NUM_USERS, anomaly_rate=ANOMALY_RATE
    )
    transaction_gen = TransactionGenerator(
        num_users=NUM_USERS, anomaly_rate=ANOMALY_RATE
    )

    # Start producer threads
    threads = [
        threading.Thread(
            target=run_clickstream_producer,
            args=(producer, clickstream_serializer, string_serializer, clickstream_gen),
            daemon=True,
            name="clickstream-producer",
        ),
        threading.Thread(
            target=run_transaction_producer,
            args=(producer, transaction_serializer, string_serializer, transaction_gen),
            daemon=True,
            name="transaction-producer",
        ),
        threading.Thread(
            target=log_stats,
            args=(clickstream_gen, transaction_gen),
            daemon=True,
            name="stats-logger",
        ),
    ]

    for t in threads:
        t.start()
        logger.info(f"Started thread: {t.name}")

    # Wait for shutdown signal
    try:
        while running:
            time.sleep(1)
    except KeyboardInterrupt:
        running = False

    # Graceful shutdown
    logger.info("Flushing producer buffers...")
    remaining = producer.flush(timeout=10)
    if remaining > 0:
        logger.warning(f"{remaining} messages were not delivered")

    logger.info("Generator shutdown complete.")


if __name__ == "__main__":
    main()
