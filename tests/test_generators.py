"""
Unit Tests for Data Generators
================================
Tests event schema compliance and anomaly injection rates.
"""

import sys
import os
import unittest
from datetime import datetime, timezone

# Add parent dirs to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "generator"))

from clickstream_generator import ClickstreamGenerator, UserSession
from transaction_generator import TransactionGenerator, UserProfile


class TestClickstreamGenerator(unittest.TestCase):
    """Test the clickstream event generator."""

    def setUp(self):
        self.generator = ClickstreamGenerator(num_users=10, anomaly_rate=0.1)

    def test_event_has_required_fields(self):
        """Events must contain all Avro-required fields."""
        event = self.generator.generate_event()
        required_fields = [
            "event_id", "user_id", "session_id", "event_type",
            "page_url", "timestamp", "user_agent", "ip_address",
            "geo_country", "device_type",
        ]
        for field in required_fields:
            self.assertIn(field, event, f"Missing field: {field}")

    def test_event_id_is_uuid(self):
        """Event IDs should be valid UUID format."""
        event = self.generator.generate_event()
        self.assertRegex(
            event["event_id"],
            r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$|^MALFORMED",
        )

    def test_timestamp_is_positive_integer(self):
        """Timestamps should be positive millisecond epoch values."""
        event = self.generator.generate_event()
        self.assertIsInstance(event["timestamp"], int)
        self.assertGreater(event["timestamp"], 0)

    def test_event_type_is_valid(self):
        """Event types should be from the defined enum."""
        valid_types = {
            "PAGE_VIEW", "ADD_TO_CART", "REMOVE_FROM_CART",
            "CHECKOUT", "PURCHASE", "SEARCH", "LOGIN", "LOGOUT",
        }
        for _ in range(50):
            event = self.generator.generate_event()
            self.assertIn(event["event_type"], valid_types)

    def test_device_type_is_valid(self):
        """Device types should be from the defined enum."""
        valid_devices = {"DESKTOP", "MOBILE", "TABLET"}
        for _ in range(50):
            event = self.generator.generate_event()
            self.assertIn(event["device_type"], valid_devices)

    def test_geo_country_is_two_char(self):
        """Country codes should be ISO 3166-1 alpha-2."""
        for _ in range(20):
            event = self.generator.generate_event()
            self.assertEqual(len(event["geo_country"]), 2)

    def test_anomaly_injection(self):
        """Anomalies should be injected at roughly the configured rate."""
        # With 100% anomaly rate, all events should be anomalous
        gen = ClickstreamGenerator(num_users=10, anomaly_rate=1.0)
        for _ in range(50):
            gen.generate_event()
        self.assertEqual(gen.stats["anomaly_events"], 50)

    def test_user_session_lifecycle(self):
        """User sessions should progress through states."""
        session = UserSession("TEST-USER")
        self.assertFalse(session.is_done)

        # Generate events until session ends (sessions have 5-20 page max)
        for _ in range(50):
            event = session.generate_event()
            if session.is_done:
                break

        self.assertTrue(session.is_done)

    def test_stats_tracking(self):
        """Stats should accurately track event counts."""
        gen = ClickstreamGenerator(num_users=5, anomaly_rate=0.0)
        for _ in range(10):
            gen.generate_event()
        self.assertEqual(gen.stats["total_events"], 10)


class TestTransactionGenerator(unittest.TestCase):
    """Test the transaction event generator."""

    def setUp(self):
        self.generator = TransactionGenerator(num_users=10, anomaly_rate=0.1)

    def test_event_has_required_fields(self):
        """Events must contain all Avro-required fields."""
        event = self.generator.generate_event()
        required_fields = [
            "transaction_id", "user_id", "amount", "currency",
            "merchant_id", "merchant_name", "merchant_category",
            "card_type", "card_last_four", "timestamp",
            "ip_address", "geo_country", "is_international",
            "transaction_type", "status",
        ]
        for field in required_fields:
            self.assertIn(field, event, f"Missing field: {field}")

    def test_amount_is_positive(self):
        """Transaction amounts should be positive."""
        for _ in range(50):
            event = self.generator.generate_event()
            self.assertGreater(event["amount"], 0)

    def test_card_type_is_valid(self):
        """Card types should be from the defined enum."""
        valid_cards = {"VISA", "MASTERCARD", "AMEX", "DISCOVER"}
        for _ in range(50):
            event = self.generator.generate_event()
            self.assertIn(event["card_type"], valid_cards)

    def test_transaction_type_is_valid(self):
        """Transaction types should be from the defined enum."""
        valid_types = {"PURCHASE", "REFUND", "TRANSFER", "WITHDRAWAL"}
        for _ in range(50):
            event = self.generator.generate_event()
            self.assertIn(event["transaction_type"], valid_types)

    def test_card_last_four_format(self):
        """Card last four should be 4 digits."""
        event = self.generator.generate_event()
        self.assertEqual(len(event["card_last_four"]), 4)
        self.assertTrue(event["card_last_four"].isdigit())

    def test_currency_format(self):
        """Currency should be a 3-letter code."""
        valid_currencies = {"USD", "EUR", "GBP", "CAD", "AUD", "JPY", "INR"}
        for _ in range(20):
            event = self.generator.generate_event()
            self.assertIn(event["currency"], valid_currencies)

    def test_high_value_anomaly(self):
        """High-value anomalies should exceed $10,000."""
        gen = TransactionGenerator(num_users=10, anomaly_rate=1.0)
        high_value_found = False
        for _ in range(100):
            event = gen.generate_event()
            if event["amount"] >= 10000:
                high_value_found = True
                break
        # With 100% anomaly rate, we should see high-value events
        self.assertTrue(high_value_found)

    def test_user_profile_persistence(self):
        """User profiles should maintain consistent card info."""
        gen = TransactionGenerator(num_users=5, anomaly_rate=0.0)
        profile = gen._get_profile("USER-0001")
        card = profile.card_type
        last_four = profile.card_last_four

        # Same user should always have the same card
        profile2 = gen._get_profile("USER-0001")
        self.assertEqual(profile2.card_type, card)
        self.assertEqual(profile2.card_last_four, last_four)


if __name__ == "__main__":
    unittest.main()
