from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
TOPIC_PREFIX = "smartcity/waste/"


@dataclass
class SmartBin:
    id: str
    lat: float
    lng: float
    fill_level: int
    battery_level: int
    temperature: float

    def tick(self) -> dict:
        regular_growth = random.randint(1, 8)
        anomaly_jump = random.randint(22, 40) if random.random() < 0.07 else 0
        collection_drop = random.randint(40, 75) if self.fill_level > 90 and random.random() < 0.20 else 0

        self.fill_level = max(0, min(100, self.fill_level + regular_growth + anomaly_jump - collection_drop))
        self.battery_level = max(25, self.battery_level - random.randint(0, 1))
        self.temperature = round(10 + random.random() * 20, 1)

        payload = asdict(self)
        payload["status"] = "ALERT" if anomaly_jump else ("FULL" if self.fill_level > 85 else "OK")
        payload["timestamp"] = datetime.now(timezone.utc).isoformat()
        return payload


bins = [
    SmartBin("bin_1", 50.4548, 30.5231, 18, 98, 18.2),
    SmartBin("bin_2", 50.4512, 30.5194, 24, 97, 18.0),
    SmartBin("bin_3", 50.4470, 30.5170, 31, 96, 17.5),
    SmartBin("bin_4", 50.4444, 30.5110, 10, 95, 17.8),
    SmartBin("bin_5", 50.4583, 30.5296, 42, 94, 18.6),
    SmartBin("bin_6", 50.4610, 30.5215, 65, 93, 18.9),
    SmartBin("bin_7", 50.4405, 30.5030, 27, 92, 19.1),
    SmartBin("bin_8", 50.4486, 30.5387, 56, 91, 19.4),
    SmartBin("bin_9", 50.4640, 30.5095, 73, 90, 19.7),
    SmartBin("bin_10", 50.4360, 30.5260, 12, 89, 20.0),
]


def main() -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=f"sim-{random.randint(1000, 9999)}")
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    print("Simulator started. Publishing telemetry every 5 seconds...")

    try:
        while True:
            for smart_bin in bins:
                payload = smart_bin.tick()
                topic = f"{TOPIC_PREFIX}{smart_bin.id}"
                client.publish(topic, json.dumps(payload))
                print(f"{smart_bin.id}: {payload['fill_level']}% | battery={payload['battery_level']} | status={payload['status']}")
            time.sleep(5)
    except KeyboardInterrupt:
        print("Simulator stopped.")
        client.disconnect()


if __name__ == "__main__":
    main()
