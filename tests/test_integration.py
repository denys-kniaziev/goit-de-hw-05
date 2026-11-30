import os
import random
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.serializer import JsonSerializer

from config import BOOTSTRAP_SERVERS


ROOT = Path(__file__).resolve().parents[1]


@unittest.skipUnless(
    os.getenv("RUN_KAFKA_INTEGRATION") == "1",
    "Set RUN_KAFKA_INTEGRATION=1 to test against a running broker.",
)
class KafkaPipelineTests(unittest.TestCase):
    def test_concurrent_sensors_and_boundary_routing(self):
        suffix = f"test_{uuid.uuid4().hex[:12]}"
        topics = [
            f"building_sensors_{suffix}",
            f"temperature_alerts_{suffix}",
            f"humidity_alerts_{suffix}",
        ]
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
        producer = None
        processor = None
        sensors = []
        env = {**os.environ, "KAFKA_TOPIC_SUFFIX": suffix, "PYTHONUNBUFFERED": "1"}
        with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as log:
            try:
                admin.create_topics([
                    NewTopic(topic, num_partitions=2, replication_factor=1)
                    for topic in topics
                ])
                processor = subprocess.Popen(
                    [sys.executable, "process_sensors.py"],
                    cwd=ROOT, env=env, stdout=log, stderr=log,
                )
                for sensor_id, seed in [("101", 7), ("202", 17)]:
                    sensors.append(subprocess.Popen(
                        [sys.executable, "sensor_producer.py", "--sensor-id", sensor_id,
                         "--count", "8", "--interval", "0.05", "--seed", str(seed)],
                        cwd=ROOT, env=env, stdout=log, stderr=log,
                    ))
                for process in sensors:
                    self.assertEqual(process.wait(timeout=30), 0)

                producer = KafkaProducer(
                    bootstrap_servers=BOOTSTRAP_SERVERS,
                    value_serializer=JsonSerializer(),
                    acks="all",
                )
                boundaries = [
                    (40, 20), (40, 80), (25, 50), (40.01, 50),
                    (39, 19.99), (39, 80.01), (45, 15), (45, 85),
                ]
                for temperature, humidity in boundaries:
                    producer.send(topics[0], key=b"boundary", value={
                        "sensor_id": "boundary",
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "temperature": temperature,
                        "humidity": humidity,
                    }).get(timeout=10)

                raw = self.read_records([topics[0]], 24)
                self.assertEqual(len(raw), 24)
                self.assertEqual(Counter(r.value["sensor_id"] for r in raw),
                                 {"101": 8, "202": 8, "boundary": 8})
                for sensor_id, seed in [("101", 7), ("202", 17)]:
                    rng = random.Random(seed)
                    expected_values = [
                        (round(rng.uniform(25, 45), 2), round(rng.uniform(15, 85), 2))
                        for _ in range(8)
                    ]
                    actual_values = [
                        (r.value["temperature"], r.value["humidity"])
                        for r in raw if r.value["sensor_id"] == sensor_id
                    ]
                    self.assertEqual(actual_values, expected_values)

                def identity(value):
                    return (value["sensor_id"], value["timestamp"],
                            value["temperature"], value["humidity"])

                expected = Counter()
                for record in raw:
                    value = record.value
                    if value["temperature"] > 40:
                        expected[(topics[1], identity(value))] += 1
                    if value["humidity"] < 20 or value["humidity"] > 80:
                        expected[(topics[2], identity(value))] += 1
                alerts = self.read_records(topics[1:], sum(expected.values()))
                actual = Counter((r.topic, identity(r.value)) for r in alerts)
                self.assertEqual(actual, expected)
                for record in alerts:
                    self.assertTrue(record.value["message"])
                    expected_type = "temperature" if record.topic == topics[1] else "humidity"
                    self.assertEqual(record.value["alert_type"], expected_type)
                self.assertIsNone(processor.poll(), "Processor exited unexpectedly")
                print(f"\nKafka integration: 24 readings, {len(alerts)} correctly routed alerts.")
            finally:
                for process in sensors + ([processor] if processor else []):
                    if process.poll() is None:
                        process.terminate()
                        process.wait(timeout=10)
                if producer:
                    producer.close(timeout=10)
                # Only remove the three unique topics created by this test.
                existing = set(admin.list_topics())
                owned = [topic for topic in topics if topic in existing]
                if owned:
                    admin.delete_topics(owned)
                admin.close()
                log.seek(0)
                if self._outcome and not self._outcome.success:
                    print(log.read())

    def read_records(self, topics, expected_count):
        consumer = KafkaConsumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=None,
            value_deserializer=JsonSerializer(),
        )
        try:
            partitions = [
                TopicPartition(topic, partition)
                for topic in topics
                for partition in sorted(consumer.partitions_for_topic(topic))
            ]
            consumer.assign(partitions)
            consumer.seek_to_beginning(*partitions)
            records = []
            deadline = time.monotonic() + 30
            while len(records) < expected_count and time.monotonic() < deadline:
                for batch in consumer.poll(timeout_ms=500).values():
                    records.extend(batch)
            return records
        finally:
            consumer.close()


if __name__ == "__main__":
    unittest.main()
