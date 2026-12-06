"""Print what arrives on a topic (use it to check that the producer's messages reach Kafka).
Adapted from DE2026/lab9/kafka-consumer/consumer.py.

    python producer/consumer.py ns-stops
"""
import sys

from kafka import KafkaConsumer

topic = sys.argv[1]
bootstrap = sys.argv[2] if len(sys.argv) > 2 else "localhost:9092"
consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap, auto_offset_reset="earliest")
for msg in consumer:
    print(msg.value.decode("utf-8"))
