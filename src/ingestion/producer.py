"""
Kafka producer for IoT telemetry ingestion.

Implements batched, compressed message production with delivery guarantees.
Uses linger.ms + batch.size for throughput optimization and lz4 compression
to reduce network overhead from high-frequency sensor payloads.
"""

import json
import logging
from typing import Any, Optional

from confluent_kafka import Producer, KafkaError
from src.utils.config import get_config
from src.utils.metrics import MESSAGES_PRODUCED, PRODUCE_ERRORS, PRODUCE_LATENCY

logger = logging.getLogger(__name__)


class TelemetryProducer:
    """
    High-throughput Kafka producer optimized for IoT telemetry fan-in.

    Design decisions:
    - lz4 compression: best throughput/ratio tradeoff for small JSON payloads
    - linger.ms=50: batches messages for ~50ms before sending, trades latency
      for throughput (acceptable for telemetry, not for user-facing events)
    - acks=all: durability guarantee; combined with idempotent=True for
      exactly-once production semantics
    - Partitioning by device_id: ensures per-device ordering without
      global ordering bottleneck
    """

    def __init__(self, topic: str = "iot.telemetry.raw"):
        self._config = get_config()
        self._topic = topic
        self._producer = Producer({
            "bootstrap.servers": self._config.kafka_brokers,
            "compression.type": "lz4",
            "linger.ms": 50,
            "batch.size": 65536,  # 64KB batches
            "acks": "all",
            "enable.idempotence": True,
            "max.in.flight.requests.per.connection": 5,
            "retries": 3,
            "retry.backoff.ms": 100,
        })

    def produce(self, device_id: str, payload: dict[str, Any]) -> None:
        """
        Produce a telemetry message, partitioned by device_id.

        The device_id key ensures all messages from a single device land in the
        same partition, preserving temporal ordering per device. This is critical
        for downstream consumers that compute rolling aggregations.

        Args:
            device_id: Unique device identifier (used as partition key)
            payload: Telemetry data dict (must include 'message_uuid' for
                     downstream idempotent writes)
        """
        if "message_uuid" not in payload:
            raise ValueError(
                "Payload must include 'message_uuid' for idempotent processing"
            )

        try:
            with PRODUCE_LATENCY.time():
                self._producer.produce(
                    topic=self._topic,
                    key=device_id.encode("utf-8"),
                    value=json.dumps(payload).encode("utf-8"),
                    callback=self._delivery_callback,
                )
            self._producer.poll(0)  # trigger callbacks without blocking
            MESSAGES_PRODUCED.inc()
        except KafkaError as e:
            PRODUCE_ERRORS.inc()
            logger.error(f"Failed to produce message for device {device_id}: {e}")
            raise

    def _delivery_callback(self, err: Optional[KafkaError], msg) -> None:
        """Async delivery report callback."""
        if err is not None:
            PRODUCE_ERRORS.inc()
            logger.error(f"Delivery failed: {err}")
        else:
            logger.debug(
                f"Delivered to {msg.topic()}[{msg.partition()}] @ offset {msg.offset()}"
            )

    def flush(self, timeout: float = 10.0) -> int:
        """Flush pending messages. Returns number of messages still in queue."""
        return self._producer.flush(timeout)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.flush()
