from kafka import KafkaConsumer
import json

print("Kafka analytics consumer starting...")

consumer = KafkaConsumer(
    "events",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="analytics-group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

total_value = 0
event_count = 0

print("Analytics consumer connected. Processing messages...")

for message in consumer:
    event = message.value
    value = event.get("value", 0)

    total_value += value
    event_count += 1

    average = total_value / event_count

    print(
        f"[ANALYTICS] count={event_count} | "
        f"total={total_value} | "
        f"average={average:.2f}"
    )
