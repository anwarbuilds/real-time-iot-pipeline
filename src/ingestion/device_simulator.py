"""
Synthetic IoT device simulator for pipeline testing and development.

Generates realistic telemetry payloads mimicking smart home appliances
(washing machines, refrigerators, air conditioners) with configurable
device count, emission intervals, and anomaly injection rates.
"""

import argparse
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from src.ingestion.producer import TelemetryProducer

logger = logging.getLogger(__name__)

# Device type definitions with realistic telemetry ranges
DEVICE_PROFILES: dict[str, dict[str, Any]] = {
    "washing_machine": {
        "metrics": {
            "power_watts": {"min": 0, "max": 2200, "unit": "W"},
            "water_flow_lpm": {"min": 0, "max": 15, "unit": "L/min"},
            "drum_rpm": {"min": 0, "max": 1400, "unit": "RPM"},
            "vibration_g": {"min": 0.0, "max": 2.5, "unit": "g"},
            "water_temp_c": {"min": 15, "max": 90, "unit": "°C"},
        },
        "states": ["idle", "filling", "washing", "rinsing", "spinning", "draining"],
    },
    "refrigerator": {
        "metrics": {
            "power_watts": {"min": 50, "max": 450, "unit": "W"},
            "compressor_temp_c": {"min": 30, "max": 85, "unit": "°C"},
            "internal_temp_c": {"min": -22, "max": 8, "unit": "°C"},
            "door_open": {"min": 0, "max": 1, "unit": "bool"},
            "defrost_active": {"min": 0, "max": 1, "unit": "bool"},
        },
        "states": ["cooling", "idle", "defrosting"],
    },
    "air_conditioner": {
        "metrics": {
            "power_watts": {"min": 0, "max": 3500, "unit": "W"},
            "room_temp_c": {"min": 16, "max": 42, "unit": "°C"},
            "set_temp_c": {"min": 16, "max": 30, "unit": "°C"},
            "compressor_freq_hz": {"min": 0, "max": 120, "unit": "Hz"},
            "airflow_cfm": {"min": 0, "max": 600, "unit": "CFM"},
        },
        "states": ["off", "cooling", "heating", "fan_only", "dehumidify"],
    },
}


def generate_device_id(device_type: str, index: int) -> str:
    """Generate deterministic device ID for reproducible simulations."""
    return f"{device_type[:3].upper()}-{index:05d}"


def generate_telemetry(
    device_id: str,
    device_type: str,
    inject_anomaly: bool = False,
) -> dict[str, Any]:
    """
    Generate a single telemetry payload.

    Args:
        device_id: Unique device identifier
        device_type: One of DEVICE_PROFILES keys
        inject_anomaly: If True, produces out-of-range values for testing
                        anomaly detection downstream

    Returns:
        Dict with message_uuid, timestamp, device metadata, and sensor readings
    """
    profile = DEVICE_PROFILES[device_type]
    metrics = {}

    for metric_name, bounds in profile["metrics"].items():
        if inject_anomaly and random.random() < 0.3:
            # Spike 150-200% above max for anomaly injection
            value = bounds["max"] * random.uniform(1.5, 2.0)
        else:
            value = random.uniform(bounds["min"], bounds["max"])

        # Round to 2 decimal places for floats
        metrics[metric_name] = round(value, 2)

    return {
        "message_uuid": str(uuid.uuid4()),
        "device_id": device_id,
        "device_type": device_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "firmware_version": "2.4.1",
        "state": random.choice(profile["states"]),
        "metrics": metrics,
    }


def run_simulator(
    num_devices: int = 100,
    interval_seconds: float = 5.0,
    anomaly_rate: float = 0.02,
    duration_seconds: float = 0,
) -> None:
    """
    Run continuous device simulation.

    Distributes devices across types roughly equally. Each tick generates
    one telemetry event per device and publishes to Kafka.

    Args:
        num_devices: Total simulated devices
        interval_seconds: Seconds between telemetry emissions per device
        anomaly_rate: Probability of injecting an anomalous reading (0.0-1.0)
        duration_seconds: Run duration; 0 = run indefinitely
    """
    device_types = list(DEVICE_PROFILES.keys())
    devices = []

    for i in range(num_devices):
        dtype = device_types[i % len(device_types)]
        devices.append((generate_device_id(dtype, i), dtype))

    logger.info(
        f"Starting simulation: {num_devices} devices, "
        f"{interval_seconds}s interval, {anomaly_rate:.1%} anomaly rate"
    )

    start_time = time.monotonic()
    messages_sent = 0

    with TelemetryProducer() as producer:
        try:
            while True:
                tick_start = time.monotonic()

                for device_id, device_type in devices:
                    inject = random.random() < anomaly_rate
                    payload = generate_telemetry(device_id, device_type, inject)
                    producer.produce(device_id, payload)
                    messages_sent += 1

                producer.flush(timeout=5.0)
                elapsed = time.monotonic() - tick_start
                logger.info(
                    f"Tick complete: {num_devices} messages in {elapsed:.2f}s "
                    f"({num_devices / elapsed:.0f} msg/s)"
                )

                # Check duration limit
                if duration_seconds > 0:
                    if time.monotonic() - start_time >= duration_seconds:
                        break

                # Sleep remaining interval
                sleep_time = max(0, interval_seconds - elapsed)
                if sleep_time > 0:
                    time.sleep(sleep_time)

        except KeyboardInterrupt:
            logger.info(f"Simulator stopped. Total messages sent: {messages_sent}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="IoT Device Simulator")
    parser.add_argument("--devices", type=int, default=100, help="Number of devices")
    parser.add_argument("--interval", type=float, default=5.0, help="Seconds between ticks")
    parser.add_argument("--anomaly-rate", type=float, default=0.02, help="Anomaly injection rate")
    parser.add_argument("--duration", type=float, default=0, help="Duration in seconds (0=infinite)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    run_simulator(args.devices, args.interval, args.anomaly_rate, args.duration)
