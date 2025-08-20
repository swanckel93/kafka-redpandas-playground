from kafka import KafkaProducer, KafkaConsumer
import json
import pytest
from kafka_test.shared.models import KafkaTopics
import time


@pytest.fixture
def prod():
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
    )
    return producer


@pytest.fixture
def cons():
    consumer = KafkaConsumer(
        KafkaTopics.SAMPLE_TOPIC,
        bootstrap_servers=["localhost:9092"],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",  # Start from beginning
    )
    return consumer


def test_sample_produce_consume(prod, cons):
    n_msgs = 10
    for i in range(n_msgs):
        msg = {"msg": f"This is msg {i+1} / {n_msgs} "}
        prod.send(KafkaTopics.SAMPLE_TOPIC, msg)
    time.sleep(2)
    start_time = time.time()
    print(f"consListening to topic {cons.topics}...")
    received_count = 0
    timeout = 5
    while received_count < n_msgs and (time.time() - start_time) < timeout:
        msg_pack = cons.poll(timeout_ms=250)

        if msg_pack:
            for topic_partition, messages in msg_pack.items():
                for msg in messages:
                    print("RECEIVED")
                    print(f"   {msg.value}")
                    received_count += 1

    print(f"Received {received_count}/{n_msgs} messages")
    cons.close()
    prod.close()
