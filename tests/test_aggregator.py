"""Tests for windowed aggregation engine."""

import time
import pytest
from src.processing.aggregator import WindowedAggregator, MetricAccumulator


class TestMetricAccumulator:

    def test_single_value(self):
        acc = MetricAccumulator()
        acc.add(42.0)
        assert acc.count == 1
        assert acc.mean == 42.0
        assert acc.min_val == 42.0
        assert acc.max_val == 42.0

    def test_multiple_values(self):
        acc = MetricAccumulator()
        for v in [10.0, 20.0, 30.0]:
            acc.add(v)
        assert acc.count == 3
        assert acc.mean == 20.0
        assert acc.min_val == 10.0
        assert acc.max_val == 30.0

    def test_reset(self):
        acc = MetricAccumulator()
        acc.add(100.0)
        acc.reset()
        assert acc.count == 0
        assert acc.mean == 0.0


class TestWindowedAggregator:

    def _make_payload(self, device_id="WAS-00001", power=1000.0):
        return {
            "device_id": device_id,
            "metrics": {"power_watts": power},
        }

    def test_add_returns_none_before_window_expires(self):
        agg = WindowedAggregator(window_seconds=60)
        result = agg.add(self._make_payload())
        assert result is None

    def test_window_expiry_returns_summary(self):
        agg = WindowedAggregator(window_seconds=0)  # immediate expiry
        time.sleep(0.01)
        result = agg.add(self._make_payload(power=500.0))
        assert result is not None
        assert result["device_id"] == "WAS-00001"
        assert "power_watts" in result["aggregations"]

    def test_separate_windows_per_device(self):
        agg = WindowedAggregator(window_seconds=60)
        agg.add(self._make_payload(device_id="A"))
        agg.add(self._make_payload(device_id="B"))
        assert agg.active_windows == 2
