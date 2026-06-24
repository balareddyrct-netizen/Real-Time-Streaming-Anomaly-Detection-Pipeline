"""
Clickstream Anomaly Processor
===============================
Implements windowed aggregations for detecting clickstream anomalies:
- Bot detection (rapid page views)
- Rapid add-to-cart
- Geo-impossible travel
- Session anomalies (purchase without cart)
"""

import os
import time
import logging
from collections import defaultdict
from datetime import datetime, timezone
from threading import Lock

logger = logging.getLogger("processor.clickstream")

# ── Configuration ────────────────────────────────────────────
BOT_THRESHOLD = int(os.getenv("CLICKSTREAM_BOT_THRESHOLD", "50"))
BOT_WINDOW_SEC = int(os.getenv("CLICKSTREAM_BOT_WINDOW_SEC", "30"))
RAPID_CART_THRESHOLD = int(os.getenv("CLICKSTREAM_RAPID_CART_THRESHOLD", "20"))
RAPID_CART_WINDOW_SEC = int(os.getenv("CLICKSTREAM_RAPID_CART_WINDOW_SEC", "10"))
GEO_THRESHOLD = int(os.getenv("CLICKSTREAM_GEO_THRESHOLD", "2"))
GEO_WINDOW_SEC = int(os.getenv("CLICKSTREAM_GEO_WINDOW_SEC", "60"))


class TumblingWindow:
    """
    A tumbling (non-overlapping, fixed-size) window that groups events
    by a key and evaluates aggregations when the window closes.
    """

    def __init__(self, window_size_sec: int):
        self.window_size_ms = window_size_sec * 1000
        self._lock = Lock()
        # Structure: {window_key: {user_id: [event_timestamps]}}
        self._windows: dict[int, dict[str, list]] = defaultdict(
            lambda: defaultdict(list)
        )

    def _get_window_key(self, timestamp_ms: int) -> int:
        """Get the window key (start time) for a given timestamp."""
        return (timestamp_ms // self.window_size_ms) * self.window_size_ms

    def add_event(self, user_id: str, timestamp_ms: int, event_data: dict):
        """Add an event to the appropriate window."""
        with self._lock:
            window_key = self._get_window_key(timestamp_ms)
            self._windows[window_key][user_id].append(
                {"timestamp": timestamp_ms, "data": event_data}
            )

    def get_and_close_expired_windows(self, current_watermark_ms: int) -> list:
        """
        Retrieve and close windows that have expired based on the watermark.
        Returns list of (window_key, user_aggregations) tuples.
        """
        with self._lock:
            expired = []
            expired_keys = [
                wk
                for wk in self._windows
                if wk + self.window_size_ms <= current_watermark_ms
            ]

            for wk in expired_keys:
                expired.append((wk, dict(self._windows[wk])))
                del self._windows[wk]

            return expired

    def peek_current(self, window_key: int, user_id: str) -> list:
        """Peek at events in an active (not yet closed) window."""
        with self._lock:
            return list(self._windows.get(window_key, {}).get(user_id, []))


class ClickstreamProcessor:
    """
    Processes clickstream events through multiple anomaly detection rules
    using tumbling and sliding window aggregations.
    """

    def __init__(self):
        # Tumbling windows for different rules
        self.bot_window = TumblingWindow(BOT_WINDOW_SEC)
        self.cart_window = TumblingWindow(RAPID_CART_WINDOW_SEC)
        self.geo_window = TumblingWindow(GEO_WINDOW_SEC)

        # Session tracking for session-anomaly detection
        self._sessions: dict[str, set] = defaultdict(set)  # session_id -> event_types
        self._session_lock = Lock()

        # Track live window counts for real-time alerting
        self._live_counts: dict[str, dict[str, int]] = defaultdict(
            lambda: defaultdict(int)
        )
        self._live_lock = Lock()

        # Metrics
        self._anomalies_detected = 0
        self._events_processed = 0

    def process_event(self, event: dict) -> list[dict]:
        """
        Process a clickstream event and return any detected anomalies.

        Args:
            event: Deserialized clickstream event dict

        Returns:
            List of anomaly dicts (may be empty if no anomalies detected)
        """
        self._events_processed += 1
        anomalies = []

        user_id = event.get("user_id", "unknown")
        timestamp_ms = event.get("timestamp", 0)
        event_type = event.get("event_type", "")
        session_id = event.get("session_id", "")
        geo_country = event.get("geo_country", "")

        # ── Rule 1: Bot Detection (rapid page views) ────────
        if event_type == "PAGE_VIEW":
            self.bot_window.add_event(user_id, timestamp_ms, event)

            # Real-time check: count events in current window
            window_key = (timestamp_ms // (BOT_WINDOW_SEC * 1000)) * (
                BOT_WINDOW_SEC * 1000
            )
            current_events = self.bot_window.peek_current(window_key, user_id)
            if len(current_events) >= BOT_THRESHOLD:
                anomaly = self._create_anomaly(
                    user_id=user_id,
                    anomaly_type="BOT_DETECTION",
                    severity="HIGH",
                    description=(
                        f"User {user_id} generated {len(current_events)} page views "
                        f"in {BOT_WINDOW_SEC}s window (threshold: {BOT_THRESHOLD})"
                    ),
                    event=event,
                    rule_details={
                        "window_sec": BOT_WINDOW_SEC,
                        "count": len(current_events),
                        "threshold": BOT_THRESHOLD,
                    },
                )
                anomalies.append(anomaly)

        # ── Rule 2: Rapid Add-to-Cart ───────────────────────
        if event_type == "ADD_TO_CART":
            self.cart_window.add_event(user_id, timestamp_ms, event)

            window_key = (timestamp_ms // (RAPID_CART_WINDOW_SEC * 1000)) * (
                RAPID_CART_WINDOW_SEC * 1000
            )
            current_events = self.cart_window.peek_current(window_key, user_id)
            if len(current_events) >= RAPID_CART_THRESHOLD:
                anomaly = self._create_anomaly(
                    user_id=user_id,
                    anomaly_type="RAPID_CART",
                    severity="MEDIUM",
                    description=(
                        f"User {user_id} added {len(current_events)} items to cart "
                        f"in {RAPID_CART_WINDOW_SEC}s window (threshold: {RAPID_CART_THRESHOLD})"
                    ),
                    event=event,
                    rule_details={
                        "window_sec": RAPID_CART_WINDOW_SEC,
                        "count": len(current_events),
                        "threshold": RAPID_CART_THRESHOLD,
                    },
                )
                anomalies.append(anomaly)

        # ── Rule 3: Geo-Impossible Travel ────────────────────
        self.geo_window.add_event(user_id, timestamp_ms, {"geo_country": geo_country})
        geo_window_key = (timestamp_ms // (GEO_WINDOW_SEC * 1000)) * (
            GEO_WINDOW_SEC * 1000
        )
        geo_events = self.geo_window.peek_current(geo_window_key, user_id)
        unique_countries = set(e["data"]["geo_country"] for e in geo_events)
        if len(unique_countries) > GEO_THRESHOLD:
            anomaly = self._create_anomaly(
                user_id=user_id,
                anomaly_type="GEO_IMPOSSIBLE",
                severity="HIGH",
                description=(
                    f"User {user_id} accessed from {len(unique_countries)} countries "
                    f"({', '.join(unique_countries)}) in {GEO_WINDOW_SEC}s window"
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

        # ── Rule 4: Session Anomaly (purchase without cart) ──
        if session_id:
            with self._session_lock:
                self._sessions[session_id].add(event_type)

                if event_type == "PURCHASE":
                    session_events = self._sessions[session_id]
                    if "ADD_TO_CART" not in session_events:
                        anomaly = self._create_anomaly(
                            user_id=user_id,
                            anomaly_type="SESSION_ANOMALY",
                            severity="LOW",
                            description=(
                                f"User {user_id} purchased without adding to cart "
                                f"in session {session_id}"
                            ),
                            event=event,
                            rule_details={
                                "session_id": session_id,
                                "session_events": list(session_events),
                            },
                        )
                        anomalies.append(anomaly)

                    # Clean up completed session
                    if event_type in ("PURCHASE", "LOGOUT"):
                        del self._sessions[session_id]

        self._anomalies_detected += len(anomalies)
        return anomalies

    def evaluate_windows(self, current_watermark_ms: int) -> list[dict]:
        """
        Evaluate and close expired windows. Called periodically.
        Returns any anomalies detected during window evaluation.
        """
        anomalies = []

        # Evaluate bot detection windows
        for window_key, user_events in self.bot_window.get_and_close_expired_windows(
            current_watermark_ms
        ):
            for user_id, events in user_events.items():
                if len(events) >= BOT_THRESHOLD:
                    anomaly = self._create_anomaly(
                        user_id=user_id,
                        anomaly_type="BOT_DETECTION",
                        severity="HIGH",
                        description=(
                            f"[Window Closed] User {user_id}: {len(events)} page views "
                            f"in {BOT_WINDOW_SEC}s window"
                        ),
                        event=events[-1]["data"] if events else {},
                        rule_details={
                            "window_key": window_key,
                            "count": len(events),
                            "threshold": BOT_THRESHOLD,
                        },
                    )
                    anomalies.append(anomaly)

        # Clean up old sessions (>30 min inactive)
        self._cleanup_stale_sessions()

        self._anomalies_detected += len(anomalies)
        return anomalies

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
            "source": "clickstream",
            "detected_at": datetime.now(timezone.utc),
            "event_timestamp": event.get("timestamp"),
            "triggering_event": {
                k: v
                for k, v in event.items()
                if k
                in (
                    "event_id",
                    "event_type",
                    "page_url",
                    "ip_address",
                    "geo_country",
                    "device_type",
                )
            },
            "rule_details": rule_details,
        }

    def _cleanup_stale_sessions(self):
        """Remove sessions that haven't had activity in 30 minutes."""
        with self._session_lock:
            # Simple cleanup: if sessions grow too large, remove oldest
            if len(self._sessions) > 10000:
                keys = list(self._sessions.keys())[:5000]
                for k in keys:
                    del self._sessions[k]

    @property
    def stats(self) -> dict:
        return {
            "events_processed": self._events_processed,
            "anomalies_detected": self._anomalies_detected,
            "active_sessions": len(self._sessions),
        }
