import argparse

from config import HUMIDITY_TOPIC, TEMPERATURE_TOPIC, TOPIC_SUFFIX, make_consumer


def main():
    parser = argparse.ArgumentParser(description="Display temperature and humidity alerts.")
    parser.add_argument("--group-id", default=f"alert_reader_{TOPIC_SUFFIX}")
    args = parser.parse_args()
    consumer = make_consumer(
        TEMPERATURE_TOPIC, HUMIDITY_TOPIC, group_id=args.group_id
    )
    print(f"Listening: {TEMPERATURE_TOPIC}, {HUMIDITY_TOPIC}", flush=True)
    try:
        for record in consumer:
            alert = record.value
            print(
                f"RECEIVED {record.topic} partition={record.partition} offset={record.offset}\n"
                f"  sensor={alert['sensor_id']} time={alert['timestamp']}\n"
                f"  temperature={alert['temperature']:.2f}C humidity={alert['humidity']:.2f}%\n"
                f"  {alert['message']}",
                flush=True,
            )
            consumer.commit()
    except KeyboardInterrupt:
        print("\nAlert reader stopped.", flush=True)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
