"""
Watermark Handler
==================
Implements event-time watermark tracking for out-of-order data handling.
Based on Apache Flink's bounded-out-of-orderness watermark strategy.
"""

import time
import logging
from collections import defaultdict
from threading import Lock

logger = logging.getLogger("processor.watermark")


class WatermarkTracker:
    """
    Tracks watermarks per partition to handle out-of-order events.

    A watermark W(t) asserts that no events with timestamp < t will arrive.
    Events arriving after the watermark minus allowed lateness are considered
    "late" and are dropped (with metrics tracking).

    This mimics Apache Flink's BoundedOutOfOrdernessWatermarks strategy.
    """

    def __init__(self, allowed_lateness_sec: int = 10):
        self.allowed_lateness_ms = allowed_lateness_sec * 1000
        self._max_timestamps: dict[str, int] = defaultdict(int)
        self._watermarks: dict[str, int] = defaultdict(int)
        self._lock = Lock()

        # Metrics
        self._total_events = 0
        self._late_events = 0
        self._on_time_events = 0

    def process_event(self, partition_key: str, event_timestamp_ms: int) -> bool:
        """
        Process an event and determine if it is on-time or late.

        Args:
            partition_key: Key for partitioning watermarks (e.g., topic-partition)
            event_timestamp_ms: Event timestamp in milliseconds

        Returns:
            True if the event is on-time (should be processed)
            False if the event is late (should be dropped)
        """
        with self._lock:
            self._total_events += 1

            current_watermark = self._watermarks[partition_key]

            # Check if event is late
            if event_timestamp_ms < (current_watermark - self.allowed_lateness_ms):
                self._late_events += 1
                lateness_sec = (current_watermark - event_timestamp_ms) / 1000
                logger.debug(
                    f"Late event dropped | partition={partition_key} "
                    f"event_ts={event_timestamp_ms} watermark={current_watermark} "
                    f"late_by={lateness_sec:.1f}s"
                )
                return False

            # Update max timestamp for this partition
            if event_timestamp_ms > self._max_timestamps[partition_key]:
                self._max_timestamps[partition_key] = event_timestamp_ms

            self._on_time_events += 1
            return True

    def advance_watermarks(self):
        """
        Advance watermarks based on the maximum observed timestamps.
        Called periodically (e.g., every second) by the processor.

        Watermark = max_timestamp - allowed_lateness
        """
        with self._lock:
            for partition_key, max_ts in self._max_timestamps.items():
                new_watermark = max_ts - self.allowed_lateness_ms
                if new_watermark > self._watermarks[partition_key]:
                    old_wm = self._watermarks[partition_key]
                    self._watermarks[partition_key] = new_watermark
                    logger.debug(
                        f"Watermark advanced | partition={partition_key} "
                        f"{old_wm} → {new_watermark} "
                        f"(max_ts={max_ts})"
                    )

    def get_watermark(self, partition_key: str) -> int:
        """Get the current watermark for a partition."""
        with self._lock:
            return self._watermarks.get(partition_key, 0)

    @property
    def stats(self) -> dict:
        """Get watermark statistics."""
        with self._lock:
            total = max(self._total_events, 1)
            return {
                "total_events": self._total_events,
                "on_time_events": self._on_time_events,
                "late_events": self._late_events,
                "late_percentage": round(self._late_events / total * 100, 2),
                "partitions_tracked": len(self._watermarks),
                "watermarks": dict(self._watermarks),
            }

    def reset_stats(self):
        """Reset statistics counters (watermarks are preserved)."""
        with self._lock:
            self._total_events = 0
            self._late_events = 0
            self._on_time_events = 0
