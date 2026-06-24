"""
Transaction Fraud Processor
=============================
Implements windowed aggregations for detecting transaction anomalies:
- Velocity fraud (rapid repeated transactions)
- High-value transactions
- Geo-velocity (impossible travel)
- Statistical outlier (Z-score)
- Unusual hours
"""

import os
import math
import logging
from collections import defaultdict, deque
from datetime import datetime, timezone
from threading import Lock

logger = logging.getLogger("processor.transaction")

# ── Configuration ────────────────────────────────────────────
VELOCITY_THRESHOLD = int(os.getenv("TRANSACTION_VELOCITY_THRESHOLD", "10"))
VELOCITY_WINDOW_SEC = int(os.getenv("TRANSACTION_VELOCITY_WINDOW_SEC", "5"))
HIGH_VALUE_THRESHOLD = float(os.getenv("TRANSACTION_HIGH_VALUE_THRESHOLD", "10000.0"))
GEO_THRESHOLD = int(os.getenv("TRANSACTION_GEO_THRESHOLD", "3"))
GEO_WINDOW_SEC = int(os.getenv("TRANSACTION_GEO_WINDOW_SEC", "60"))
ZSCORE_THRESHOLD = float(os.getenv("TRANSACTION_ZSCORE_THRESHOLD", "3.0"))
ZSCORE_WINDOW_SEC = int(os.getenv("TRANSACTION_ZSCORE_WINDOW_SEC", "300"))
UNUSUAL_HOUR_START = int(os.getenv("TRANSACTION_UNUSUAL_HOUR_START", "2"))
UNUSUAL_HOUR_END = int(os.getenv("TRANSACTION_UNUSUAL_HOUR_END", "5"))


class SlidingWindow:
    """
    A sliding window that maintains events within a time range.
    Supports overlapping windows (e.g., 5s window sliding every 1s).
    """

    def __init__(self, window_size_sec: int):
        self.window_size_ms = window_size_sec * 1000
        self._lock = Lock()
        # Structure: {user_id: deque of (timestamp_ms, event_data)}
        self._events: dict[str, deque] = defaultdict(deque)

    def add_event(self, user_id: str, timestamp_ms: int, event_data: dict):
        """Add an event and evict expired events."""
        with self._lock:
            self._events[user_id].append((timestamp_ms, event_data))
            self._evict_expired(user_id, timestamp_ms)

    def get_window_events(self, user_id: str, current_timestamp_ms: int) -> list:
        """Get all events within the window for a user."""
        with self._lock:
            self._evict_expired(user_id, current_timestamp_ms)
            return list(self._events[user_id])

    def count_in_window(self, user_id: str, current_timestamp_ms: int) -> int:
        """Count events within the window for a user."""
        return len(self.get_window_events(user_id, current_timestamp_ms))

    def _evict_expired(self, user_id: str, current_timestamp_ms: int):
        """Remove events that have fallen outside the window."""
        cutoff = current_timestamp_ms - self.window_size_ms
        while (
            self._events[user_id]
            and self._events[user_id][0][0] < cutoff
        ):
            self._events[user_id].popleft()

    def cleanup(self):
        """Remove empty user entries to prevent memory leaks."""
        with self._lock:
            empty_keys = [k for k, v in self._events.items() if not v]
            for k in empty_keys:
                del self._events[k]


class RunningStatistics:
    """
    Maintains running mean and standard deviation for Z-score calculation
    using Welford's online algorithm. No need to store all values.
    """

    def __init__(self):
        self._lock = Lock()
        # Per-user statistics
        self._stats: dict[str, dict] = defaultdict(
            lambda: {"count": 0, "mean": 0.0, "m2": 0.0}
        )

    def update(self, user_id: str, value: float):
        """Update running statistics with a new value."""
        with self._lock:
            s = self._stats[user_id]
            s["count"] += 1
            delta = value - s["mean"]
            s["mean"] += delta / s["count"]
            delta2 = value - s["mean"]
            s["m2"] += delta * delta2

    def get_zscore(self, user_id: str, value: float) -> float:
        """Calculate Z-score for a value given user's historical distribution."""
        with self._lock:
            s = self._stats.get(user_id)
            if not s or s["count"] < 5:
                return 0.0  # Not enough data for meaningful Z-score

            variance = s["m2"] / s["count"]
            std_dev = math.sqrt(variance) if variance > 0 else 0.0

            if std_dev == 0:
                return 0.0

            return abs(value - s["mean"]) / std_dev

    def get_user_stats(self, user_id: str) -> dict:
        """Get statistics for a user."""
        with self._lock:
            s = self._stats.get(user_id)
            if not s:
                return {"count": 0, "mean": 0.0, "std_dev": 0.0}

            variance = s["m2"] / max(s["count"], 1)
            return {
                "count": s["count"],
                "mean": round(s["mean"], 2),
                "std_dev": round(math.sqrt(variance) if variance > 0 else 0.0, 2),
            }


class TransactionProcessor:
    """
    Processes transaction events through multiple fraud detection rules
    using sliding windows and statistical analysis.
    """

    def __init__(self):
        # Sliding windows
        self.velocity_window = SlidingWindow(VELOCITY_WINDOW_SEC)
        self.geo_window = SlidingWindow(GEO_WINDOW_SEC)

        # Running statistics for Z-score
        self.amount_stats = RunningStatistics()

        # Metrics
        self._anomalies_detected = 0
        self._events_processed = 0
        self._lock = Lock()

    def process_event(self, event: dict) -> list[dict]:
        """
        Process a transaction event and return any detected anomalies.

        Args:
            event: Deserialized transaction event dict

        Returns:
            List of anomaly dicts (may be empty if no anomalies detected)
        """
        with self._lock:
            self._events_processed += 1

        anomalies = []

        user_id = event.get("user_id", "unknown")
        timestamp_ms = event.get("timestamp", 0)
        amount = event.get("amount", 0.0)
        geo_country = event.get("geo_country", "")

        # ── Rule 1: Velocity Fraud ──────────────────────────
        self.velocity_window.add_event(user_id, timestamp_ms, event)
        velocity_count = self.velocity_window.count_in_window(user_id, timestamp_ms)

        if velocity_count >= VELOCITY_THRESHOLD:
            anomaly = self._create_anomaly(
                user_id=user_id,
                anomaly_type="VELOCITY_FRAUD",
                severity="CRITICAL",
                description=(
                    f"User {user_id} made {velocity_count} transactions "
                    f"in {VELOCITY_WINDOW_SEC}s (threshold: {VELOCITY_THRESHOLD})"
                ),
                event=event,
                rule_details={
                    "window_sec": VELOCITY_WINDOW_SEC,
                    "count": velocity_count,
                    "threshold": VELOCITY_THRESHOLD,
                },
            )
            anomalies.append(anomaly)

        # ── Rule 2: High-Value Transaction ──────────────────
        if amount >= HIGH_VALUE_THRESHOLD:
            anomaly = self._create_anomaly(
                user_id=user_id,
                anomaly_type="HIGH_VALUE",
                severity="HIGH",
                description=(
                    f"User {user_id} made a ${amount:,.2f} transaction "
                    f"(threshold: ${HIGH_VALUE_THRESHOLD:,.2f})"
                ),
                event=event,
                rule_details={
                    "amount": amount,
                    "threshold": HIGH_VALUE_THRESHOLD,
                    "currency": event.get("currency", "USD"),
                },
            )
            anomalies.append(anomaly)

        # ── Rule 3: Geo-Velocity ────────────────────────────
        self.geo_window.add_event(
            user_id, timestamp_ms, {"geo_country": geo_country}
        )
        geo_events = self.geo_window.get_window_events(user_id, timestamp_ms)
        unique_countries = set(e[1]["geo_country"] for e in geo_events)

        if len(unique_countries) >= GEO_THRESHOLD:
            anomaly = self._create_anomaly(
                user_id=user_id,
                anomaly_type="GEO_VELOCITY",
                severity="CRITICAL",
                description=(
                    f"User {user_id} transacted from {len(unique_countries)} countries "
                    f"({', '.join(unique_countries)}) in {GEO_WINDOW_SEC}s"
                ),
                event=event,
                rule_details={
                    "window_sec": GEO_WINDOW_SEC,
                    "countries": list(unique_countries),
                    "count": len(unique_countries),
                    "threshold": GEO_THRESHOLD,
                },
            )
            anomalies.append(anomaly)

        # ── Rule 4: Statistical Outlier (Z-Score) ───────────
        zscore = self.amount_stats.get_zscore(user_id, amount)
        self.amount_stats.update(user_id, amount)

        if zscore >= ZSCORE_THRESHOLD:
            user_stats = self.amount_stats.get_user_stats(user_id)
            anomaly = self._create_anomaly(
                user_id=user_id,
                anomaly_type="STATISTICAL_OUTLIER",
                severity="MEDIUM",
                description=(
                    f"User {user_id}: ${amount:,.2f} transaction has Z-score "
                    f"{zscore:.2f} (threshold: {ZSCORE_THRESHOLD}). "
                    f"User avg: ${user_stats['mean']:,.2f} ± ${user_stats['std_dev']:,.2f}"
                ),
                event=event,
                rule_details={
                    "amount": amount,
                    "zscore": round(zscore, 2),
                    "threshold": ZSCORE_THRESHOLD,
                    "user_mean": user_stats["mean"],
                    "user_std": user_stats["std_dev"],
                    "user_txn_count": user_stats["count"],
                },
            )
            anomalies.append(anomaly)

        # ── Rule 5: Unusual Hours ───────────────────────────
        if timestamp_ms > 0:
            event_hour = datetime.fromtimestamp(
                timestamp_ms / 1000, tz=timezone.utc
            ).hour
            if UNUSUAL_HOUR_START <= event_hour < UNUSUAL_HOUR_END:
                anomaly = self._create_anomaly(
                    user_id=user_id,
                    anomaly_type="UNUSUAL_HOURS",
                    severity="LOW",
                    description=(
                        f"User {user_id} transacted at {event_hour}:00 UTC "
                        f"(unusual hours: {UNUSUAL_HOUR_START}-{UNUSUAL_HOUR_END})"
                    ),
                    event=event,
                    rule_details={
                        "event_hour_utc": event_hour,
                        "unusual_range": f"{UNUSUAL_HOUR_START}-{UNUSUAL_HOUR_END}",
                    },
                )
                anomalies.append(anomaly)

        with self._lock:
            self._anomalies_detected += len(anomalies)

        return anomalies

    def periodic_cleanup(self):
        """Periodic cleanup of expired window data."""
        self.velocity_window.cleanup()
        self.geo_window.cleanup()

    def _create_anomaly(
        self,
        user_id: str,
        anomaly_type: str,
        severity: str,
        description: str,
        event: dict,
        rule_details: dict,
    ) -> dict:
        """Create a standardized anomaly document."""
        return {
            "user_id": user_id,
            "anomaly_type": anomaly_type,
            "severity": severity,
            "description": description,
            "source": "transaction",
            "detected_at": datetime.now(timezone.utc),
            "event_timestamp": event.get("timestamp"),
            "triggering_event": {
                k: v
                for k, v in event.items()
                if k
                in (
                    "transaction_id",
                    "amount",
                    "currency",
                    "merchant_name",
                    "merchant_category",
                    "card_type",
                    "ip_address",
                    "geo_country",
                    "transaction_type",
                )
            },
            "rule_details": rule_details,
        }

    @property
    def stats(self) -> dict:
        with self._lock:
            return {
                "events_processed": self._events_processed,
                "anomalies_detected": self._anomalies_detected,
            }
