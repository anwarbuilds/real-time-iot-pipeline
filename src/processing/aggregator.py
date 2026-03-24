"""
Windowed aggregation engine for real-time telemetry summarization.

Computes rolling statistics (mean, max, min, count) over configurable
time windows per device. Used for anomaly scoring and energy dashboards.
"""

import time
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class MetricAccumulator:
    """Accumulates streaming statistics without storing raw values."""
    count: int = 0
    total: float = 0.0
    min_val: float = float("inf")
    max_val: float = float("-inf")

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value
        self.min_val = min(self.min_val, value)
        self.max_val = max(self.max_val, value)

    @property
    def mean(self) -> float:
        return self.total / self.count if self.count > 0 else 0.0

    def to_dict(self) -> dict[str, float]:
        return {
            "count": self.count,
            "mean": round(self.mean, 2),
            "min": round(self.min_val, 2),
            "max": round(self.max_val, 2),
        }

    def reset(self) -> None:
        self.count = 0
        self.total = 0.0
        self.min_val = float("inf")
        self.max_val = float("-inf")


@dataclass
class DeviceWindow:
    """Aggregation window for a single device."""
    device_id: str
    window_start: float = field(default_factory=time.monotonic)
    metrics: dict[str, MetricAccumulator] = field(default_factory=lambda: defaultdict(MetricAccumulator))

    def add_metrics(self, payload_metrics: dict[str, float]) -> None:
        for name, value in payload_metrics.items():
            self.metrics[name].add(value)

    def summary(self) -> dict[str, Any]:
        return {
            "device_id": self.device_id,
            "window_duration_s": round(time.monotonic() - self.window_start, 1),
            "aggregations": {
                name: acc.to_dict() for name, acc in self.metrics.items()
            },
        }

    def reset(self) -> None:
        self.window_start = time.monotonic()
        for acc in self.metrics.values():
            acc.reset()


class WindowedAggregator:
    """
    Manages per-device aggregation windows.

    When a window expires (exceeds window_seconds), the aggregated summary
    is emitted and the window resets. Summaries can be forwarded to Redis
    for serving or to a Kafka topic for downstream analytics.

    Trade-off: using wall-clock windows (not event-time) means late-arriving
    events may land in the wrong window. Acceptable for monitoring dashboards;
    for billing accuracy, event-time windowing with watermarks would be needed.
    """

    def __init__(self, window_seconds: int = 60):
        self._window_seconds = window_seconds
        self._windows: dict[str, DeviceWindow] = {}

    def add(self, enriched_payload: dict[str, Any]) -> dict[str, Any] | None:
        """
        Add a telemetry event to the appropriate device window.

        Returns the window summary dict if the window has expired and was
        flushed, None otherwise.
        """
        device_id = enriched_payload["device_id"]
        metrics = enriched_payload.get("metrics", {})

        if device_id not in self._windows:
            self._windows[device_id] = DeviceWindow(device_id=device_id)

        window = self._windows[device_id]
        window.add_metrics(metrics)

        # Check window expiry
        elapsed = time.monotonic() - window.window_start
        if elapsed >= self._window_seconds:
            summary = window.summary()
            window.reset()
            logger.debug(f"Window flushed for {device_id}: {summary['aggregations'].get('power_watts', {})}")
            return summary

        return None

    @property
    def active_windows(self) -> int:
        return len(self._windows)
