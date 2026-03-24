"""
Environment-based configuration with sensible defaults.
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class PipelineConfig:
    kafka_brokers: str
    mongo_uri: str
    mongo_database: str
    redis_host: str
    redis_port: int


def get_config() -> PipelineConfig:
    return PipelineConfig(
        kafka_brokers=os.getenv("KAFKA_BROKERS", "localhost:9092"),
        mongo_uri=os.getenv("MONGO_URI", "mongodb://localhost:27017"),
        mongo_database=os.getenv("MONGO_DATABASE", "iot_telemetry"),
        redis_host=os.getenv("REDIS_HOST", "localhost"),
        redis_port=int(os.getenv("REDIS_PORT", "6379")),
    )
