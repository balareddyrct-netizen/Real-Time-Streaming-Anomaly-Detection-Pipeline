"""
Unit Tests for Stream Processors
===================================
Tests windowed aggregation logic, watermark behavior,
and anomaly flagging accuracy.
"""

import sys
import os
import unittest
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "processor"))

from watermark import WatermarkTracker
from clickstream_processor import ClickstreamProcessor, TumblingWindow
from transaction_processor import (
    TransactionProcessor,
    SlidingWindow,
    RunningStatistics,
)


class TestWatermarkTracker(unittest.TestCase):
    """Test the watermark tracking for out-of-order events."""

    def test_on_time_event_accepted(self):
        """Events within the watermark should be accepted."""
        tracker = WatermarkTracker(allowed_lateness_sec=10)
        now_ms = int(time.time() * 1000)

        result = tracker.process_event("p0", now_ms)
        self.assertTrue(result)

    def test_late_event_rejected(self):
        """Events significantly behind the watermark should be rejected."""
        tracker = WatermarkTracker(allowed_lateness_sec=5)
        now_ms = int(time.time() * 1000)

        # Process a recent event to establish watermark
        tracker.process_event("p0", now_ms)
        tracker.advance_watermarks()

        # Try processing a very old event (30 seconds late)
        old_event_ms = now_ms - 30000
        result = tracker.process_event("p0", old_event_ms)
        self.assertFalse(result)

    def test_watermark_advancement(self):
        """Watermarks should advance to max_timestamp - allowed_lateness."""
        tracker = WatermarkTracker(allowed_lateness_sec=10)
        now_ms = int(time.time() * 1000)

        tracker.process_event("p0", now_ms)
        tracker.advance_watermarks()

        expected_wm = now_ms - 10000
        actual_wm = tracker.get_watermark("p0")
        self.assertEqual(actual_wm, expected_wm)

    def test_per_partition_watermarks(self):
        """Each partition should have its own watermark."""
        tracker = WatermarkTracker(allowed_lateness_sec=5)
        now_ms = int(time.time() * 1000)

        tracker.process_event("p0", now_ms)
        tracker.process_event("p1", now_ms - 5000)
        tracker.advance_watermarks()

        self.assertNotEqual(
            tracker.get_watermark("p0"), tracker.get_watermark("p1")
        )

    def test_stats_tracking(self):
        """Stats should accurately track on-time vs late events."""
        tracker = WatermarkTracker(allowed_lateness_sec=5)
        now_ms = int(time.time() * 1000)

        # Process events
        tracker.process_event("p0", now_ms)
        tracker.advance_watermarks()

        tracker.process_event("p0", now_ms + 1000)  # on-time
        tracker.process_event("p0", now_ms - 30000)  # late

        stats = tracker.stats
        self.assertEqual(stats["on_time_events"], 2)
        self.assertEqual(stats["late_events"], 1)


class TestTumblingWindow(unittest.TestCase):
    """Test tumbling window aggregation."""

    def test_events_grouped_by_window(self):
        """Events in the same time window should be grouped together."""
        window = TumblingWindow(window_size_sec=30)
        base_ts = 1000000 * 30000  # Nice round number

        window.add_event("user1", base_ts, {"data": 1})
        window.add_event("user1", base_ts + 5000, {"data": 2})
        window.add_event("user1", base_ts + 10000, {"data": 3})

        events = window.peek_current(
            (base_ts // 30000) * 30000, "user1"
        )
        self.assertEqual(len(events), 3)

    def test_different_users_separated(self):
        """Events from different users in the same window should be separate."""
        window = TumblingWindow(window_size_sec=30)
        base_ts = 1000000 * 30000

        window.add_event("user1", base_ts, {"data": 1})
        window.add_event("user2", base_ts, {"data": 2})

        window_key = (base_ts // 30000) * 30000
        user1_events = window.peek_current(window_key, "user1")
        user2_events = window.peek_current(window_key, "user2")

        self.assertEqual(len(user1_events), 1)
        self.assertEqual(len(user2_events), 1)

    def test_expired_windows_closed(self):
        """Expired windows should be retrievable and removed."""
        window = TumblingWindow(window_size_sec=10)
        base_ts = 100000

        window.add_event("user1", base_ts, {"data": 1})

        # Advance watermark past the window
        expired = window.get_and_close_expired_windows(base_ts + 20000)
        self.assertEqual(len(expired), 1)

        # Window should be empty now
        expired2 = window.get_and_close_expired_windows(base_ts + 30000)
        self.assertEqual(len(expired2), 0)


class TestSlidingWindow(unittest.TestCase):
    """Test sliding window aggregation."""

    def test_events_within_window(self):
        """Only events within the window should be returned."""
        window = SlidingWindow(window_size_sec=5)
        base_ts = int(time.time() * 1000)

        window.add_event("user1", base_ts - 6000, {"data": 3})  # out of window (added first)
        window.add_event("user1", base_ts - 3000, {"data": 1})  # in window
        window.add_event("user1", base_ts - 1000, {"data": 2})  # in window

        events = window.get_window_events("user1", base_ts)
        self.assertEqual(len(events), 2)

    def test_count_in_window(self):
        """Count should reflect events within the time window."""
        window = SlidingWindow(window_size_sec=5)
        base_ts = int(time.time() * 1000)

        for i in range(5):
            window.add_event("user1", base_ts - i * 1000, {"data": i})

        count = window.count_in_window("user1", base_ts)
        self.assertEqual(count, 5)

    def test_old_events_evicted(self):
        """Events older than the window should be evicted."""
        window = SlidingWindow(window_size_sec=2)
        base_ts = int(time.time() * 1000)

        window.add_event("user1", base_ts - 5000, {"data": "old"})
        window.add_event("user1", base_ts, {"data": "new"})

        count = window.count_in_window("user1", base_ts)
        self.assertEqual(count, 1)


class TestRunningStatistics(unittest.TestCase):
    """Test the Welford online statistics calculator."""

    def test_mean_calculation(self):
        """Mean should be accurate."""
        stats = RunningStatistics()
        values = [10, 20, 30, 40, 50]
        for v in values:
            stats.update("user1", v)

        user_stats = stats.get_user_stats("user1")
        self.assertAlmostEqual(user_stats["mean"], 30.0, places=1)

    def test_zscore_normal_value(self):
        """Normal values should have low Z-scores."""
        stats = RunningStatistics()
        for v in [10, 20, 15, 18, 12, 22, 17]:
            stats.update("user1", v)

        zscore = stats.get_zscore("user1", 16.0)
        self.assertLess(zscore, 1.0)

    def test_zscore_outlier(self):
        """Outliers should have high Z-scores."""
        stats = RunningStatistics()
        for v in [10, 12, 11, 10, 13, 11, 12, 10]:
            stats.update("user1", v)

        zscore = stats.get_zscore("user1", 100.0)
        self.assertGreater(zscore, 3.0)

    def test_insufficient_data(self):
        """Z-score should be 0 with insufficient data."""
        stats = RunningStatistics()
        stats.update("user1", 10)

        zscore = stats.get_zscore("user1", 100.0)
        self.assertEqual(zscore, 0.0)


class TestClickstreamProcessor(unittest.TestCase):
    """Test clickstream anomaly detection rules."""

    def test_normal_event_no_anomaly(self):
        """Normal events should not trigger anomalies."""
        proc = ClickstreamProcessor()
        event = {
            "event_id": "test-1",
            "user_id": "USER-0001",
            "session_id": "session-1",
            "event_type": "PAGE_VIEW",
            "page_url": "https://shop.example.com/products",
            "timestamp": int(time.time() * 1000),
            "geo_country": "US",
        }
        anomalies = proc.process_event(event)
        self.assertEqual(len(anomalies), 0)

    def test_session_anomaly_detection(self):
        """PURCHASE without ADD_TO_CART should be flagged."""
        proc = ClickstreamProcessor()
        event = {
            "event_id": "test-1",
            "user_id": "USER-0001",
            "session_id": "session-purchase-no-cart",
            "event_type": "PURCHASE",
            "page_url": "https://shop.example.com/checkout",
            "timestamp": int(time.time() * 1000),
            "geo_country": "US",
        }
        anomalies = proc.process_event(event)

        session_anomalies = [
            a for a in anomalies if a["anomaly_type"] == "SESSION_ANOMALY"
        ]
        self.assertEqual(len(session_anomalies), 1)


class TestTransactionProcessor(unittest.TestCase):
    """Test transaction fraud detection rules."""

    def test_high_value_detection(self):
        """Transactions above threshold should be flagged."""
        proc = TransactionProcessor()
        event = {
            "transaction_id": "txn-1",
            "user_id": "USER-0001",
            "amount": 15000.00,
            "currency": "USD",
            "timestamp": int(time.time() * 1000),
            "geo_country": "US",
        }
        anomalies = proc.process_event(event)

        high_value = [a for a in anomalies if a["anomaly_type"] == "HIGH_VALUE"]
        self.assertEqual(len(high_value), 1)

    def test_normal_amount_no_high_value(self):
        """Normal amounts should not trigger high-value alerts."""
        proc = TransactionProcessor()
        event = {
            "transaction_id": "txn-1",
            "user_id": "USER-0001",
            "amount": 50.00,
            "currency": "USD",
            "timestamp": int(time.time() * 1000),
            "geo_country": "US",
        }
        anomalies = proc.process_event(event)

        high_value = [a for a in anomalies if a["anomaly_type"] == "HIGH_VALUE"]
        self.assertEqual(len(high_value), 0)

    def test_stats_tracking(self):
        """Processor stats should accurately track counts."""
        proc = TransactionProcessor()
        for i in range(5):
            proc.process_event({
                "transaction_id": f"txn-{i}",
                "user_id": "USER-0001",
                "amount": 50.0,
                "currency": "USD",
                "timestamp": int(time.time() * 1000),
                "geo_country": "US",
            })
        self.assertEqual(proc.stats["events_processed"], 5)


if __name__ == "__main__":
    unittest.main()
