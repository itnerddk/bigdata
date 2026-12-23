"""Creates the topics with the partition counts from Architecture.md 4.2."""
import argparse

from f1pit.schemas import ALL, DLQ_TOPIC, INGEST_TOPIC


def topic_partitions():
    topics = {INGEST_TOPIC: 12, DLQ_TOPIC: 3}
    topics.update({dataset.topic: dataset.partitions for dataset in ALL.values()})
    return topics


def main():
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--replication", type=int, default=3)
    args = parser.parse_args()

    settings = {"min.insync.replicas": str(min(2, args.replication))}
    new = [
        NewTopic(name, partitions, args.replication, config=settings)
        for name, partitions in topic_partitions().items()
    ]
    admin = AdminClient({"bootstrap.servers": args.bootstrap})  # must outlive its futures
    for name, future in admin.create_topics(new).items():
        try:
            future.result()
            print("created", name)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            print("exists ", name)


if __name__ == "__main__":
    main()
