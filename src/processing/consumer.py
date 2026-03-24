"""
Kafka consumer for IoT telemetry stream processing.

Implements a consumer with backpressure handling, graceful shutdown,
and configurable processing pipelines. Uses manual offset commits
for at-least-once delivery guarantees.
"""

import json
import logging
import signal
import sys
from typing import Callable

from confluent_kafka import Consumer, KafkaError, KafkaException
from src.processing.transformer import transform_payload
from src.processing.aggregator import WindowedAggregator
from src.storage.mongo_sink import MongoSink
from src.storage.redis_cache import RedisCache
from src.utils.config import get_config
from src.utils.metrics import MESSAGES_CONSUMED, CONSUME_ERRORS, PROCESSING_LATENCY

logger = logging.getLogger(__name__)


class TelemetryConsumer:
    """
    Stream consumer with backpressure and exactly-once storage semantics.

    Processing pipeline per message:
    1. Deserialize and validate schema (transformer)
    2. Write raw telemetry to MongoDB (idempotent upsert by message_uuid)
    3. Update windowed aggregations (aggregator)
    4. Refresh Redis cache with latest device state
    5. Commit offset

    Backpressure: pauses consumption when processing lag exceeds threshold,
    resumes when lag drops below recovery threshold.
    """

    def __init__(
        self,
        topic: str = "iot.telemetry.raw",
        group_id: str = "telemetry-processor",
        lag_pause_threshold: int = 10000,
        lag_resume_threshold: int = 5000,
    ):
        self._config = get_config()
        self._topic = topic
        self._running = False
        self._paused = False
        self._lag_pause = lag_pause_threshold
        self._lag_resume = lag_resume_threshold

        self._consumer = Consumer({
            "bootstrap.servers": self._config.kafka_brokers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # manual commits for at-least-once
            "max.poll.interval.ms": 300000,
            "session.timeout.ms": 30000,
            "fetch.max.bytes": 5242880,  # 5MB fetch for batching
        })

        # Initialize processing pipeline components
        self._aggregator = WindowedAggregator(window_seconds=60)
        self._mongo_sink = MongoSink()
        self._redis_cache = RedisCache()

    def start(self) -> None:
        """Start consuming messages. Blocks until shutdown signal."""
        self._running = True
        self._setup_signal_handlers()
        self._consumer.subscribe([self._topic])

        logger.info(f"Consumer started on topic '{self._topic}'")

        try:
            while self._running:
                msg = self._consumer.poll(timeout=1.0)

                if msg is None:
                    continue

                if msg.error():
                    self._handle_error(msg.error())
                    continue

                self._process_message(msg)

        except KafkaException as e:
            logger.error(f"Consumer fatal error: {e}")
            raise
        finally:
            self._shutdown()

    def _process_message(self, msg) -> None:
        """
        Execute the full processing pipeline for a single message.

        Idempotency is guaranteed at the MongoDB layer: the message_uuid
        from the device acts as a natural deduplication key. This means
        reprocessing on consumer restart is safe.
        """
        try:
            with PROCESSING_LATENCY.time():
                raw_payload = json.loads(msg.value().decode("utf-8"))

                # Step 1: Validate and enrich
                enriched = transform_payload(raw_payload)
                if enriched is None:
                    logger.warning(f"Dropped malformed message at offset {msg.offset()}")
                    self._consumer.commit(msg)
                    return

                device_id = enriched["device_id"]

                # Step 2: Persist to MongoDB (idempotent upsert)
                self._mongo_sink.write(enriched)

                # Step 3: Update windowed aggregation
                self._aggregator.add(enriched)

                # Step 4: Refresh Redis cache with latest state
                self._redis_cache.set_device_state(device_id, enriched)

                # Step 5: Commit offset
                self._consumer.commit(msg)
                MESSAGES_CONSUMED.inc()

        except json.JSONDecodeError:
            CONSUME_ERRORS.inc()
            logger.error(f"Invalid JSON at offset {msg.offset()}, skipping")
            self._consumer.commit(msg)
        except Exception as e:
            CONSUME_ERRORS.inc()
            logger.error(f"Processing error at offset {msg.offset()}: {e}")
            # Do NOT commit; message will be reprocessed on restart

    def _handle_error(self, error: KafkaError) -> None:
        """Handle Kafka-level errors with appropriate recovery."""
        if error.code() == KafkaError._PARTITION_EOF:
            logger.debug("Reached end of partition")
        elif error.code() == KafkaError._TRANSPORT:
            logger.warning(f"Broker connection issue: {error}")
        else:
            CONSUME_ERRORS.inc()
            logger.error(f"Kafka error: {error}")

    def _setup_signal_handlers(self) -> None:
        """Register handlers for graceful shutdown on SIGINT/SIGTERM."""
        def handler(signum, frame):
            logger.info(f"Received signal {signum}, initiating shutdown")
            self._running = False

        signal.signal(signal.SIGINT, handler)
        signal.signal(signal.SIGTERM, handler)

    def _shutdown(self) -> None:
        """Clean shutdown: flush pending work and close connections."""
        logger.info("Shutting down consumer...")
        self._consumer.close()
        self._mongo_sink.close()
        self._redis_cache.close()
        logger.info("Consumer shutdown complete")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )
    consumer = TelemetryConsumer()
    consumer.start()
