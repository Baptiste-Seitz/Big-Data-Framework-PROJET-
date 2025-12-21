from kafka import KafkaConsumer
import json

# --- Kafka Analytics Consumer ---
# This consumer reads events from Kafka and computes simple real-time statistics

print("Kafka analytics consumer starting...")

# Kafka consumer configuration
consumer = KafkaConsumer(
    "events",                            # Topic to subscribe to
    bootstrap_servers="localhost:9092",  # Kafka broker address
    auto_offset_reset="earliest",        # Read from the beginning if no offset is stored
    enable_auto_commit=True,             # Automatically commit offsets
    group_id="analytics-group",           # Consumer group for analytics processing
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),  # JSON message decoding
)

# Variables used for real-time aggregation
total_value = 0
event_count = 0

print("Analytics consumer connected. Processing messages...")

# Continuous consumption loop
for message in consumer:
    event = message.value
    value = event.get("value", 0)

    # Update aggregated metrics
    total_value += value
    event_count += 1

    # Compute running average
    average = total_value / event_count

    # Display analytics results
    print(
        f"[ANALYTICS] count={event_count} | "
        f"total={total_value} | "
        f"average={average:.2f}"
    )
