# Real-Time IoT Telemetry Pipeline

A production-grade, event-driven data pipeline for ingesting, processing, and serving IoT telemetry from smart home appliances in real time. Built to replace legacy batch ETL workflows with a streaming-first architecture.

## Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌─────────────────┐     ┌──────────────┐
│  IoT Devices    │────▸│    Kafka      │────▸│   Stream        │────▸│  MongoDB      │
│  (Simulators)   │     │  (Ingestion)  │     │  Processor      │     │  (Raw Store)  │
└─────────────────┘     └──────────────┘     └────────┬────────┘     └──────────────┘
                                                      │
                                              ┌───────▼────────┐     ┌──────────────┐
                                              │   Aggregation  │────▸│    Redis      │
                                              │   Engine       │     │  (Cache/Serve)│
                                              └───────┬────────┘     └──────────────┘
                                                      │
                                              ┌───────▼────────┐
                                              │   CDC Layer     │
                                              │  (Debezium)     │
                                              └────────────────┘
```

## Problem Statement

Legacy batch ETL pipelines processing IoT appliance data introduced up to **6 hours of data staleness**, making real-time monitoring, anomaly detection, and dynamic energy optimization infeasible. This project implements the streaming alternative.

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| **Kafka over RabbitMQ** | Higher throughput for IoT-scale fan-in; native partitioning aligns with per-device ordering guarantees |
| **MongoDB for raw telemetry** | Schema flexibility for heterogeneous device payloads; time-series collections for efficient range queries |
| **Redis for serving layer** | Sub-millisecond reads for latest device state; TTL-based expiration for cache freshness |
| **Debezium CDC** | Captures downstream database mutations without coupling producers to consumers; enables audit trails |
| **Idempotent writes** | Device-generated UUIDs ensure exactly-once semantics at the storage layer despite at-least-once delivery |

## Tech Stack

- **Streaming:** Apache Kafka (confluent-kafka-python)
- **Processing:** Python with asyncio
- **Storage:** MongoDB (time-series collections), Redis
- **CDC:** Debezium (MongoDB connector)
- **Containerization:** Docker, Docker Compose
- **Monitoring:** Prometheus metrics exposition
- **Testing:** pytest, testcontainers

## Project Structure

```
real-time-iot-pipeline/
├── src/
│   ├── ingestion/
│   │   ├── __init__.py
│   │   ├── producer.py          # Kafka producer with batching and compression
│   │   └── device_simulator.py  # Synthetic IoT data generator
│   ├── processing/
│   │   ├── __init__.py
│   │   ├── consumer.py          # Kafka consumer with backpressure handling
│   │   ├── transformer.py       # Schema validation and enrichment
│   │   └── aggregator.py        # Windowed aggregations (energy, anomaly scores)
│   ├── storage/
│   │   ├── __init__.py
│   │   ├── mongo_sink.py        # MongoDB writer with idempotent upserts
│   │   └── redis_cache.py       # Redis serving layer with TTL management
│   └── utils/
│       ├── __init__.py
│       ├── config.py            # Environment-based configuration
│       └── metrics.py           # Prometheus metrics helpers
├── tests/
│   ├── test_transformer.py
│   ├── test_aggregator.py
│   └── test_mongo_sink.py
├── config/
│   ├── kafka_config.yml
│   └── debezium_connector.json
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

## Quick Start

```bash
# Clone and start infrastructure
git clone https://github.com/anwarbuilds/real-time-iot-pipeline.git
cd real-time-iot-pipeline
docker-compose up -d

# Install dependencies
pip install -r requirements.txt

# Run the device simulator (generates synthetic telemetry)
python -m src.ingestion.device_simulator --devices 100 --interval 5

# Start the stream processor
python -m src.processing.consumer
```

## Performance Characteristics

| Metric | Value |
|--------|-------|
| Ingestion throughput | ~12,000 msgs/sec (single partition) |
| End-to-end latency | < 2 seconds (ingestion to Redis) |
| Cache hit ratio | ~94% for latest-state queries |
| Storage compression | ~3.2x with Kafka lz4 + MongoDB zstd |

## Design Patterns Used

- **Fan-in ingestion:** Many devices to partitioned Kafka topics, keyed by device_id for ordering
- **Idempotent consumers:** Deduplication via device-generated message UUIDs stored in MongoDB
- **Materialized views:** Redis stores pre-computed latest state per device, refreshed on each event
- **Backpressure handling:** Consumer pause/resume based on processing lag thresholds
- **Schema evolution:** Payload versioning with backward-compatible transformations

## Future Work

- [ ] Kubernetes HPA integration for autoscaling consumers based on consumer lag
- [ ] Apache Flink for complex event processing (multi-device correlation)
- [ ] Data quality monitoring with Great Expectations
- [ ] Grafana dashboards for pipeline observability

## License

MIT
