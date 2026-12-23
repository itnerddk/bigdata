"""Latency of one replay: lap sent to f1.ingest -> its first recommendation in f1.recommendations.

Uses the Kafka record timestamps (the producers' clocks: Ingest's, and job 2's Spark Kafka
sink). Runs where Kafka is reachable, e.g. on the cluster:

    kubectl run latency --rm -i --restart=Never --image=localhost:32500/f1pit-source:0.1.0 \
      --overrides='{"spec":{"imagePullSecrets":[{"name":"registry-pull"}]}}' \
      -- python - --replay <replay id> < tools/latency.py

Needs only confluent-kafka. The recommendation's leading fields are decoded by hand (Avro
writes them in schema order, after the registry's 5-byte header): replay_id, session_id,
driver, lap_number, ts, trigger.
"""
import argparse
import json
import statistics
from datetime import datetime, timezone

from confluent_kafka import Consumer, TopicPartition


def read_all(bootstrap, topic):
    """Every message on the topic, from the beginning to the end as of now."""
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "latency", "enable.auto.commit": False})
    partitions = consumer.list_topics(topic, timeout=30).topics[topic].partitions
    ends = {}
    for p in partitions:
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)
        if high:
            ends[p] = high
    consumer.assign([TopicPartition(topic, p, 0) for p in ends])
    while ends:
        message = consumer.poll(5)
        if message is None:
            break
        if message.error():
            continue
        yield message
        if message.offset() + 1 >= ends.get(message.partition(), 0):
            ends.pop(message.partition(), None)
    consumer.close()


def varint(data, i):
    shift = result = 0
    while True:
        byte = data[i]
        i += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return (result >> 1) ^ -(result & 1), i  # zigzag
        shift += 7


def text(data, i):
    length, i = varint(data, i)
    return data[i:i + length].decode(), i + length


def recommendation_head(value):
    i = 5  # registry header
    replay_id, i = text(value, i)
    _, i = text(value, i)  # session_id
    driver, i = text(value, i)
    lap, i = varint(value, i)
    _, i = varint(value, i)  # ts
    trigger, i = text(value, i)
    return replay_id, driver, lap, trigger


def percentile(values, share):
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(share * len(ordered)))]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--replay", required=True)
    parser.add_argument("--timeline", type=int, default=60, help="seconds per timeline row, 0 = off")
    args = parser.parse_args()

    sent = {}
    for message in read_all(args.bootstrap, "f1.ingest"):
        try:
            envelope = json.loads(message.value())
        except ValueError:
            continue
        if envelope.get("replay_id") == args.replay and envelope.get("dataset") == "laps":
            lap = int(float(envelope["row"]["LapNumber"]))
            sent[(envelope["driver"], lap)] = message.timestamp()[1]

    first = {}
    for message in read_all(args.bootstrap, "f1.recommendations"):
        replay_id, driver, lap, trigger = recommendation_head(message.value())
        if replay_id == args.replay and trigger == "lap":
            key = (driver, lap)
            first[key] = min(first.get(key, message.timestamp()[1]), message.timestamp()[1])

    pairs = sorted((sent[k], (first[k] - sent[k]) / 1000) for k in first if k in sent)
    latencies = [latency for _, latency in pairs]
    if not latencies:
        print(f"no matching laps ({len(sent)} sent, {len(first)} recommended)")
        return
    print(f"laps sent {len(sent)}, recommended {len(first)}, matched {len(latencies)}")
    print(
        f"lap -> recommendation: median {statistics.median(latencies):.2f} s, "
        f"p95 {percentile(latencies, 0.95):.2f} s, max {max(latencies):.2f} s, "
        f"within 2 s {sum(x <= 2 for x in latencies) / len(latencies):.1%}"
    )
    if args.timeline:
        print("timeline (wall clock UTC, laps sent in the window: median / max latency)")
        window = args.timeline * 1000
        rows = {}
        for at, latency in pairs:
            rows.setdefault(at // window, []).append(latency)
        for slot, values in sorted(rows.items()):
            moment = datetime.fromtimestamp(slot * window / 1000, timezone.utc).strftime("%H:%M")
            print(f"  {moment}  {len(values):4d} laps  {statistics.median(values):6.2f} s  {max(values):6.2f} s")


if __name__ == "__main__":
    main()
