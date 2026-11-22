"""Ingest (Architecture.md 4.1): sends each line from the source, unchanged, to f1.ingest."""
import argparse
import json
import sys

from f1pit.schemas import INGEST_TOPIC


def message_key(line):
    try:
        message = json.loads(line)
        key = str(message["replay_id"])
        if message.get("driver"):
            key += f":{message['driver']}"
        return key.encode()
    except (ValueError, KeyError, TypeError, AttributeError):
        return None  # still sent on: deciding what is unparseable is job 0's task


def run(lines, producer, topic=INGEST_TOPIC):
    failed = []

    def delivered(error, _message):
        if error is not None:
            failed.append(error)

    sent = 0
    for raw in lines:
        line = raw.rstrip(b"\r\n")
        if not line:
            continue
        key = message_key(line)
        while True:
            try:
                producer.produce(topic, value=line, key=key, on_delivery=delivered)
                break
            except BufferError:  # local queue full: wait instead of dropping
                producer.poll(0.1)
        producer.poll(0)
        sent += 1
    unflushed = producer.flush(60)
    return sent, len(failed) + unflushed


def main():
    from confluent_kafka import Producer

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    args = parser.parse_args()
    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 15,
        "compression.type": "lz4",
        # librdkafka hashes keys with CRC32 by default, Spark's Java client with murmur2
        "partitioner": "murmur2_random",
    })
    sent, failed = run(iter(sys.stdin.buffer.readline, b""), producer)
    print(f"ingest: {sent} sent, {failed} failed", file=sys.stderr)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
