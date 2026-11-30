import argparse
import random
import time
import uuid
from datetime import datetime, timezone

from config import SENSORS_TOPIC, make_producer


def make_reading(sensor_id, rng):
    return {
        "sensor_id": sensor_id,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "temperature": round(rng.uniform(25, 45), 2),
        "humidity": round(rng.uniform(15, 85), 2),
    }


def main():
    parser = argparse.ArgumentParser(description="Send readings from one IoT sensor.")
    parser.add_argument("--sensor-id", default=uuid.uuid4().hex[:8])
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--count", type=int, default=0, help="0 means run until Ctrl+C.")
    parser.add_argument("--seed", type=int, help="Optional random seed.")
    args = parser.parse_args()
    if args.interval < 0 or args.count < 0:
        parser.error("interval and count must not be negative")

    rng = random.Random(args.seed)
    producer = make_producer()
    sent = 0
    print(f"Sensor {args.sensor_id} -> {SENSORS_TOPIC}", flush=True)
    try:
        while args.count == 0 or sent < args.count:
            reading = make_reading(args.sensor_id, rng)
            metadata = producer.send(
                SENSORS_TOPIC, key=args.sensor_id, value=reading
            ).get(timeout=10)
            sent += 1
            print(
                f"{reading['timestamp']} sensor={args.sensor_id} "
                f"temperature={reading['temperature']:.2f}C "
                f"humidity={reading['humidity']:.2f}% "
                f"SENT partition={metadata.partition} offset={metadata.offset}",
                flush=True,
            )
            if args.count == 0 or sent < args.count:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nSensor stopped.", flush=True)
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
