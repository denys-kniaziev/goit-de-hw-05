import random
import unittest
from datetime import datetime

from config import HUMIDITY_TOPIC, TEMPERATURE_TOPIC
from process_sensors import build_alerts
from sensor_producer import make_reading


class ThresholdTests(unittest.TestCase):
    def reading(self, temperature, humidity):
        return {
            "sensor_id": "101",
            "timestamp": "2026-11-30T12:00:00+00:00",
            "temperature": temperature,
            "humidity": humidity,
        }

    def test_threshold_boundaries(self):
        cases = [
            (40, 20, []), (40, 80, []), (25, 50, []),
            (40.01, 50, [TEMPERATURE_TOPIC]),
            (39, 19.99, [HUMIDITY_TOPIC]),
            (39, 80.01, [HUMIDITY_TOPIC]),
            (45, 15, [TEMPERATURE_TOPIC, HUMIDITY_TOPIC]),
            (45, 85, [TEMPERATURE_TOPIC, HUMIDITY_TOPIC]),
        ]
        for temperature, humidity, expected in cases:
            with self.subTest(temperature=temperature, humidity=humidity):
                reading = self.reading(temperature, humidity)
                alerts = build_alerts(reading)
                self.assertEqual([topic for topic, _ in alerts], expected)
                for _, alert in alerts:
                    for field, value in reading.items():
                        self.assertEqual(alert[field], value)
                    self.assertTrue(alert["message"])

    def test_sensor_id_ranges_and_timestamp(self):
        rng = random.Random(42)
        for _ in range(1000):
            reading = make_reading("same-sensor", rng)
            self.assertEqual(reading["sensor_id"], "same-sensor")
            self.assertTrue(25 <= reading["temperature"] <= 45)
            self.assertTrue(15 <= reading["humidity"] <= 85)
            self.assertIsNotNone(datetime.fromisoformat(reading["timestamp"]).tzinfo)


if __name__ == "__main__":
    unittest.main()
