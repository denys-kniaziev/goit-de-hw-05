import os

from kafka import KafkaConsumer, KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092").split(",")
TOPIC_SUFFIX = os.getenv("KAFKA_TOPIC_SUFFIX", "denys_kniaziev")
SENSORS_TOPIC = f"building_sensors_{TOPIC_SUFFIX}"
TEMPERATURE_TOPIC = f"temperature_alerts_{TOPIC_SUFFIX}"
HUMIDITY_TOPIC = f"humidity_alerts_{TOPIC_SUFFIX}"
TOPICS = (SENSORS_TOPIC, TEMPERATURE_TOPIC, HUMIDITY_TOPIC)


def make_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=JsonSerializer(),
        key_serializer=DefaultSerializer(),
        acks="all",
        enable_idempotence=True,
        max_block_ms=10000,
        request_timeout_ms=10000,
    )


def make_consumer(*topics, group_id):
    return KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=1,
        value_deserializer=JsonSerializer(),
    )
