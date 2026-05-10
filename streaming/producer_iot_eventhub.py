import json
import os
import random
import time
from datetime import datetime, timezone

from azure.eventhub import EventHubProducerClient, EventData


EVENT_HUB_CONNECTION_STRING = os.getenv("EVENT_HUB_CONNECTION_STRING")
EVENT_HUB_NAME = "evh-iot-telemetry"

if not EVENT_HUB_CONNECTION_STRING:
    raise RuntimeError("Missing EVENT_HUB_CONNECTION_STRING environment variable.")


producer = EventHubProducerClient.from_connection_string(
    conn_str=EVENT_HUB_CONNECTION_STRING,
    eventhub_name=EVENT_HUB_NAME,
)


MACHINE_IDS = [f"MCH-{1000 + i}" for i in range(50)]


def generate_event() -> dict:
    machine_id = random.choice(MACHINE_IDS)

    temperature = random.uniform(60, 90)
    vibration = random.uniform(0.2, 1.5)
    pressure = random.uniform(80, 120)
    rpm = random.randint(1000, 5000)
    power_consumption = random.uniform(20, 100)

    anomaly = random.random() < 0.05

    if anomaly:
        temperature += random.uniform(20, 45)
        vibration += random.uniform(2.5, 5.5)
        pressure += random.uniform(15, 35)

    failure_risk_score = min(
        0.99,
        (0.25 if temperature > 100 else 0)
        + (0.35 if vibration > 4 else 0)
        + (0.2 if pressure > 130 else 0)
        + random.uniform(0, 0.25),
    )

    return {
        "event_id": f"EVT-{int(time.time() * 1000)}-{random.randint(1000, 9999)}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "machine_id": machine_id,
        "temperature": round(temperature, 2),
        "vibration": round(vibration, 2),
        "pressure": round(pressure, 2),
        "rpm": rpm,
        "power_consumption": round(power_consumption, 2),
        "failure_risk_score": round(failure_risk_score, 2),
        "is_anomaly": anomaly,
        "source": "factorypulse-simulator",
    }


def main() -> None:
    print("Starting FactoryPulse IoT producer. Press CTRL+C to stop.")

    try:
        while True:
            event_batch = producer.create_batch()

            for _ in range(10):
                payload = generate_event()
                event_batch.add(EventData(json.dumps(payload)))

            producer.send_batch(event_batch)
            print("Sent 10 telemetry events")
            time.sleep(5)

    except KeyboardInterrupt:
        print("Producer stopped.")

    finally:
        producer.close()


if __name__ == "__main__":
    main()