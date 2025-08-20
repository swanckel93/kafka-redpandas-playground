from kafka import KafkaProducer
import json
import time
from kafka_test.shared.models import KafkaTopics

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda x: json.dumps(x).encode("utf-8"),
)

# Send some test messages
for i in range(5):
    message = {"id": i, "message": f"Hello from microservice {i}"}
    producer.send(KafkaTopics.SAMPLE_TOPIC, message)
    print(f"Sent: {message}")
    time.sleep(1)

producer.close()
