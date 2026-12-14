"""Run via docker compose exec -T dispatcher python - < scripts/test-pipeline.py."""
import json
import os
import threading
import time
import uuid

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

if os.environ.get("MQTT_HOST") != "mqtt" or os.environ.get("KAFKA_BROKER_ADDRESS") != "kafka:9092":
    raise SystemExit("Use the local demo brokers for this test")

key = str(uuid.uuid4())
url = "http://kettle-household-5:8000/predict"
namespace = uuid.UUID("799a6a67-083b-4411-a49f-c8f1acda2ff1")
device = str(uuid.uuid5(namespace, f"{key}-{url}"))
ready = threading.Event()
received = threading.Event()


def on_message(client, userdata, message):
    for point in json.loads(message.payload).get(device, []):
        if "ts" in point and "power" in point["values"]:
            received.set()


client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_subscribe = lambda *_: ready.set()
client.on_message = on_message
client.connect("mqtt", 1883)
client.subscribe("v1/gateway/telemetry")
client.loop_start()
try:
    if not ready.wait(10):
        raise SystemExit("MQTT subscription timed out")
    producer = Producer({"bootstrap.servers": "kafka:9092"})
    duration, step = 3840000, 1200000
    config = json.dumps([{"url": url, "duration": duration, "step": step}])
    # Advance event time across a full 64-minute window using a unique device.
    start = (int(time.time() * 1000) - duration - step) // step * step
    for ts in range(start, start + duration + step, 8000):
        producer.produce(
            "power-data",
            key=key,
            value=json.dumps({"power": 2000, "ts": ts}),
            headers={
                "tb_msg_md_ts": str(ts),
                "tb_msg_md_ss_aggregationProperty": "power",
                "tb_msg_md_ss_nilmDisaggregation": config,
            },
        )
    if producer.flush(15) or not received.wait(90):
        raise SystemExit("No corresponding MQTT telemetry. Check the demo logs.")
    print("Kafka, aggregator, dispatcher, NILM and MQTT passed")
finally:
    client.disconnect()
    client.loop_stop()
