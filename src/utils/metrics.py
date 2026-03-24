"""
Prometheus metrics for pipeline observability.

Exposes counters, histograms, and gauges for monitoring ingestion
throughput, processing latency, error rates, and storage health.
"""

from prometheus_client import Counter, Histogram, Gauge

# Ingestion metrics
MESSAGES_PRODUCED = Counter("telemetry_messages_produced_total", "Total messages produced to Kafka")
PRODUCE_ERRORS = Counter("telemetry_produce_errors_total", "Producer delivery failures")
PRODUCE_LATENCY = Histogram("telemetry_produce_latency_seconds", "Producer latency per message")

# Processing metrics
MESSAGES_CONSUMED = Counter("telemetry_messages_consumed_total", "Total messages consumed from Kafka")
CONSUME_ERRORS = Counter("telemetry_consume_errors_total", "Consumer processing errors")
PROCESSING_LATENCY = Histogram(
    "telemetry_processing_latency_seconds",
    "End-to-end processing latency per message",
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
)

# Transform metrics
TRANSFORM_ERRORS = Counter("telemetry_transform_errors_total", "Schema validation failures")
SCHEMA_VERSIONS = Counter("telemetry_schema_versions_total", "Messages by schema version", ["version"])

# Storage metrics
MONGO_WRITES = Counter("telemetry_mongo_writes_total", "Successful MongoDB writes")
MONGO_ERRORS = Counter("telemetry_mongo_errors_total", "MongoDB write errors")
REDIS_WRITES = Counter("telemetry_redis_writes_total", "Redis cache updates")
REDIS_HITS = Counter("telemetry_redis_hits_total", "Redis cache hits")
REDIS_MISSES = Counter("telemetry_redis_misses_total", "Redis cache misses")

# Pipeline health
CONSUMER_LAG = Gauge("telemetry_consumer_lag", "Current consumer lag in messages")
ACTIVE_WINDOWS = Gauge("telemetry_active_windows", "Number of active aggregation windows")
