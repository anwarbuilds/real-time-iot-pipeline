"""Tests for schema validation and payload transformation."""

import pytest
from src.processing.transformer import transform_payload


class TestTransformPayload:
    """Test suite for transform_payload validation and enrichment."""

    def _valid_payload(self, **overrides):
        base = {
            "message_uuid": "test-uuid-001",
            "device_id": "WAS-00001",
            "device_type": "washing_machine",
            "timestamp": "2025-01-15T10:30:00Z",
            "metrics": {
                "power_watts": 1200.5,
                "water_flow_lpm": 8.3,
            },
        }
        base.update(overrides)
        return base

    def test_valid_payload_passes(self):
        result = transform_payload(self._valid_payload())
        assert result is not None
        assert result["device_id"] == "WAS-00001"
        assert "ingested_at" in result
        assert result["schema_version"] == 2

    def test_missing_required_field_returns_none(self):
        payload = self._valid_payload()
        del payload["device_id"]
        assert transform_payload(payload) is None

    def test_unknown_device_type_returns_none(self):
        payload = self._valid_payload(device_type="toaster")
        assert transform_payload(payload) is None

    def test_non_numeric_metric_returns_none(self):
        payload = self._valid_payload(metrics={"power_watts": "high"})
        assert transform_payload(payload) is None

    def test_schema_v1_migration(self):
        payload = self._valid_payload(
            schema_version=1,
            device_info={"fw_version": "1.0.0"},
        )
        # v1 used 'reading' instead of 'metrics'
        payload["reading"] = payload.pop("metrics")
        payload["metrics"] = None  # would fail validation

        # Manually add metrics back for the migration path
        payload["reading"] = {"power_watts": 500.0}
        del payload["metrics"]

        result = transform_payload(payload)
        assert result is not None
        assert result["firmware_version"] == "1.0.0"
        assert "metrics" in result

    def test_enrichment_adds_processing_region(self):
        result = transform_payload(self._valid_payload())
        assert result["processing_region"] == "us-west-2"
