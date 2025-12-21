from kafka import KafkaConsumer
import json

print("Kafka consumer starting...")

consumer = KafkaConsumer(
    "events",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="processing-group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

print("Consumer connected. Waiting for messages...")

for message in consumer:
    event = message.value
    value = event.get("value", 0)

    if value > 50:
        print(f"[IMPORTANT EVENT] {event}")
    else:
        print(f"[IGNORED EVENT] {event}")
