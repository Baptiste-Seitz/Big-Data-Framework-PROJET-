from kafka import KafkaConsumer
import json

# --- Kafka Processing Consumer ---
# This consumer applies a simple filtering logic on incoming events

print("Kafka consumer starting...")

# Kafka consumer configuration
consumer = KafkaConsumer(
    "events",                            # Topic to subscribe to
    bootstrap_servers="localhost:9092",  # Kafka broker address
    auto_offset_reset="earliest",        # Start reading from the earliest offset if none exists
    enable_auto_commit=True,             # Automatically commit message offsets
    group_id="processing-group",          # Consumer group for processing logic
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),  # Deserialize JSON messages
)

print("Consumer connected. Waiting for messages...")

# Continuous consumption loop
for message in consumer:
    event = message.value
    value = event.get("value", 0)

    # Simple business rule:
    # Events with a value greater than 50 are considered important
    if value > 50:
        print(f"[IMPORTANT EVENT] {event}")
    else:
        print(f"[IGNORED EVENT] {event}")
