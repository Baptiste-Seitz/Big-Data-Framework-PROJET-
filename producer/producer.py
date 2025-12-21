import json
import time
from kafka import KafkaProducer

# --- Kafka Producer ---
# This producer sends simple JSON events to a Kafka topic

# Kafka broker address
BOOTSTRAP_SERVER = "localhost:9092"

# Kafka topic name
TOPIC_NAME = "events"

# Kafka producer configuration
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")  # Serialize messages as JSON
)

print("Kafka producer started...")

# Send a fixed number of demo events
for i in range(1, 11):
    message = {
        "event_id": i,          # Unique identifier for the event
        "type": "demo_event",   # Event type
        "value": i * 10         # Numeric value used by consumers
    }

    # Send message to the Kafka topic
    producer.send(TOPIC_NAME, value=message)
    print(f"Sent message: {message}")

    # Simulate a real-time data stream
    time.sleep(1)

# Ensure all messages are delivered before closing
producer.flush()
producer.close()

print("Producer finished.")
