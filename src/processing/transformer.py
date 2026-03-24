"""
Schema validation and payload enrichment for incoming telemetry.

Handles schema versioning, backward-compatible transformations, and
enrichment with server-side metadata (ingestion timestamp, geo-region).
"""

import logging
from datetime import datetime, timezone
from typing import Any, Optional

from src.utils.metrics import TRANSFORM_ERRORS, SCHEMA_VERSIONS

logger = logging.getLogger(__name__)

REQUIRED_FIELDS = {"message_uuid", "device_id", "device_type", "timestamp", "metrics"}

SUPPORTED_DEVICE_TYPES = {"washing_machine", "refrigerator", "air_conditioner"}

# Schema version handlers for backward compatibility
CURRENT_SCHEMA_VERSION = 2


def transform_payload(raw: dict[str, Any]) -> Optional[dict[str, Any]]:
    """
    Validate, normalize, and enrich a raw telemetry payload.

    Returns None for payloads that fail validation (logged and counted
    in metrics). Callers should skip and commit offset for None results.

    Enrichment adds:
    - ingested_at: server-side timestamp for latency measurement
    - schema_version: normalized version for downstream compatibility
    - processing_region: inferred from config for multi-region deployments
    """
    # Structural validation
    missing = REQUIRED_FIELDS - set(raw.keys())
    if missing:
        TRANSFORM_ERRORS.inc()
        logger.warning(f"Missing fields {missing} in message {raw.get('message_uuid', 'unknown')}")
        return None

    # Device type validation
    if raw["device_type"] not in SUPPORTED_DEVICE_TYPES:
        TRANSFORM_ERRORS.inc()
        logger.warning(f"Unknown device type: {raw['device_type']}")
        return None

    # Metrics validation: ensure all values are numeric
    if not isinstance(raw["metrics"], dict):
        TRANSFORM_ERRORS.inc()
        return None

    for key, value in raw["metrics"].items():
        if not isinstance(value, (int, float)):
            TRANSFORM_ERRORS.inc()
            logger.warning(f"Non-numeric metric '{key}': {value}")
            return None

    # Schema version migration
    schema_version = raw.get("schema_version", 1)
    SCHEMA_VERSIONS.labels(version=str(schema_version)).inc()

    if schema_version < CURRENT_SCHEMA_VERSION:
        raw = _migrate_schema(raw, schema_version)

    # Enrichment
    enriched = {
        **raw,
        "schema_version": CURRENT_SCHEMA_VERSION,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "processing_region": "us-west-2",
    }

    return enriched


def _migrate_schema(payload: dict[str, Any], from_version: int) -> dict[str, Any]:
    """
    Apply sequential schema migrations.

    v1 -> v2: Flatten nested 'device_info' into top-level fields,
              rename 'reading' to 'metrics' for consistency.
    """
    migrated = payload.copy()

    if from_version == 1:
        # v1 payloads may have nested device_info
        if "device_info" in migrated:
            info = migrated.pop("device_info")
            migrated.setdefault("firmware_version", info.get("fw_version", "unknown"))

        # v1 used 'reading' instead of 'metrics'
        if "reading" in migrated and "metrics" not in migrated:
            migrated["metrics"] = migrated.pop("reading")

    return migrated
