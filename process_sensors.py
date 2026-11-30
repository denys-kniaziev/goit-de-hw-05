import argparse

from config import (
    HUMIDITY_TOPIC,
    SENSORS_TOPIC,
    TEMPERATURE_TOPIC,
    TOPIC_SUFFIX,
    make_consumer,
    make_producer,
)


def build_alerts(reading):
    alerts = []
    temperature = reading["temperature"]
    humidity = reading["humidity"]
    if temperature > 40:
        alerts.append((TEMPERATURE_TOPIC, {
            **reading,
            "alert_type": "temperature",
            "message": f"Temperature {temperature:.2f}C exceeds 40C",
        }))
    if humidity < 20 or humidity > 80:
        alerts.append((HUMIDITY_TOPIC, {
            **reading,
            "alert_type": "humidity",
            "message": f"Humidity {humidity:.2f}% is outside [20%, 80%]",
        }))
    return alerts


def process_record(record, producer):
    reading = record.value
    print(
        f"RECEIVED sensor={reading['sensor_id']} "
        f"temperature={reading['temperature']:.2f}C humidity={reading['humidity']:.2f}% "
        f"source={record.partition}:{record.offset}",
        flush=True,
    )
    alerts = build_alerts(reading)
    if not alerts:
        print("FILTER: within limits; no alerts", flush=True)
    for topic, alert in alerts:
        print(f"FILTER: {alert['message']} -> {topic}", flush=True)
        metadata = producer.send(
            topic, key=reading["sensor_id"], value=alert
        ).get(timeout=10)
        print(
            f"SENT {metadata.topic} partition={metadata.partition} "
            f"offset={metadata.offset} sensor={reading['sensor_id']}",
            flush=True,
        )
    return alerts


def main():
    parser = argparse.ArgumentParser(description="Route sensor threshold alerts.")
    parser.add_argument("--group-id", default=f"sensor_processor_{TOPIC_SUFFIX}")
    args = parser.parse_args()
    consumer = make_consumer(SENSORS_TOPIC, group_id=args.group_id)
    producer = make_producer()
    print(f"Listening: {SENSORS_TOPIC} | group={args.group_id}", flush=True)
    try:
        for record in consumer:
            process_record(record, producer)
            # Commit only after all outgoing alerts have been acknowledged.
            consumer.commit()
    except KeyboardInterrupt:
        print("\nProcessor stopped.", flush=True)
    finally:
        consumer.close()
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
