"""Create / delete / list Kafka topics.   Adapted from DE2026/lab9/kafka-producer/kafkaadmin.py

    python producer/kafkaadmin.py create events events_out
    python producer/kafkaadmin.py list
    python producer/kafkaadmin.py delete events
"""
import argparse

from kafka.admin import KafkaAdminClient, NewTopic

ap = argparse.ArgumentParser()
ap.add_argument("action", choices=["create", "delete", "list"])
ap.add_argument("topics", nargs="*")
ap.add_argument("--bootstrap", default="localhost:9092")
ap.add_argument("--partitions", type=int, default=1)
args = ap.parse_args()

admin = KafkaAdminClient(bootstrap_servers=args.bootstrap, client_id="assignment2")
if args.action == "create":
    admin.create_topics([NewTopic(name=t, num_partitions=args.partitions, replication_factor=1) for t in args.topics])
elif args.action == "delete":
    admin.delete_topics(args.topics)
print(sorted(admin.list_topics()))
