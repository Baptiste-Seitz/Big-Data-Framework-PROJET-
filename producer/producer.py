import json
import time
from kafka import KafkaProducer

# Adresse du broker Kafka
BOOTSTRAP_SERVER = "localhost:9092"

# Nom du topic
TOPIC_NAME = "events"

# Création du producer Kafka
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("Kafka producer started...")

# Envoi de messages en boucle
for i in range(1, 11):
    message = {
        "event_id": i,
        "type": "demo_event",
        "value": i * 10
    }

    producer.send(TOPIC_NAME, value=message)
    print(f"Sent message: {message}")

    time.sleep(1)

producer.flush()
producer.close()
print("Producer finished.")
