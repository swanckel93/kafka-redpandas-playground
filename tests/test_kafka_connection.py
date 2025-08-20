# Quick connection test
from kafka import KafkaProducer


def test_connection_to_kafka_server():
    try:
        producer = KafkaProducer(bootstrap_servers=["localhost:9092"])
        print("✅ Redpanda connection successful!")
        producer.close()
    except Exception as e:
        print(f"❌ Connection failed: {e}")
