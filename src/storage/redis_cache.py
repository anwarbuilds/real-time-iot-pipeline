"""
Redis serving layer for low-latency device state queries.

Maintains materialized views of latest device state and aggregated
metrics with TTL-based expiration for cache freshness.
"""

import json
import logging
from typing import Any, Optional

import redis
from src.utils.config import get_config
from src.utils.metrics import REDIS_WRITES, REDIS_HITS, REDIS_MISSES

logger = logging.getLogger(__name__)

# Key prefixes for namespace isolation
PREFIX_STATE = "device:state:"
PREFIX_AGG = "device:agg:"


class RedisCache:
    """
    Redis-backed serving layer for real-time device state queries.

    Key design:
    - device:state:{device_id} -> latest telemetry payload (TTL: 5 min)
    - device:agg:{device_id}   -> latest aggregation summary (TTL: 10 min)

    TTL rationale: if a device stops reporting, stale state should expire
    rather than serve indefinitely. 5-minute TTL means queries will miss
    for offline devices, which is the correct semantic (unknown state !=
    last known state in safety-critical IoT contexts).
    """

    STATE_TTL_SECONDS = 300   # 5 minutes
    AGG_TTL_SECONDS = 600     # 10 minutes

    def __init__(self):
        config = get_config()
        self._client = redis.Redis(
            host=config.redis_host,
            port=config.redis_port,
            db=0,
            decode_responses=True,
            socket_connect_timeout=5,
            retry_on_timeout=True,
        )

    def set_device_state(self, device_id: str, payload: dict[str, Any]) -> None:
        """
        Update latest device state in Redis.

        Stores the full enriched payload as JSON. Uses SETEX for atomic
        set-with-TTL to avoid race conditions between SET and EXPIRE.
        """
        key = f"{PREFIX_STATE}{device_id}"
        self._client.setex(
            key,
            self.STATE_TTL_SECONDS,
            json.dumps(payload, default=str),
        )
        REDIS_WRITES.inc()

    def get_device_state(self, device_id: str) -> Optional[dict[str, Any]]:
        """Retrieve latest device state. Returns None if expired or missing."""
        key = f"{PREFIX_STATE}{device_id}"
        data = self._client.get(key)

        if data is None:
            REDIS_MISSES.inc()
            return None

        REDIS_HITS.inc()
        return json.loads(data)

    def set_aggregation(self, device_id: str, summary: dict[str, Any]) -> None:
        """Store windowed aggregation summary."""
        key = f"{PREFIX_AGG}{device_id}"
        self._client.setex(
            key,
            self.AGG_TTL_SECONDS,
            json.dumps(summary, default=str),
        )
        REDIS_WRITES.inc()

    def get_aggregation(self, device_id: str) -> Optional[dict[str, Any]]:
        """Retrieve latest aggregation for a device."""
        key = f"{PREFIX_AGG}{device_id}"
        data = self._client.get(key)

        if data is None:
            REDIS_MISSES.inc()
            return None

        REDIS_HITS.inc()
        return json.loads(data)

    def get_all_device_states(self, pattern: str = "*") -> dict[str, dict]:
        """
        Scan for all device states matching a pattern.

        Uses SCAN (not KEYS) to avoid blocking Redis on large keyspaces.
        """
        results = {}
        cursor = 0
        match_pattern = f"{PREFIX_STATE}{pattern}"

        while True:
            cursor, keys = self._client.scan(cursor, match=match_pattern, count=100)
            for key in keys:
                data = self._client.get(key)
                if data:
                    device_id = key.removeprefix(PREFIX_STATE)
                    results[device_id] = json.loads(data)

            if cursor == 0:
                break

        return results

    def close(self) -> None:
        """Close Redis connection."""
        self._client.close()
        logger.info("Redis connection closed")
