"""What the three stream jobs share."""
import argparse
import json

from pyspark.sql import functions as F

from f1pit import codec
from f1pit.events import race_event_record
from f1pit.schemas import ALL, record_fields


def arguments(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--registry", required=True)
    parser.add_argument("--checkpoint", required=True, help="on HDFS, one per job")
    parser.add_argument("--trigger", help="e.g. '200 milliseconds'")
    parser.add_argument("--shuffle-partitions", type=int, default=6)
    return parser


def read_topics(spark, bootstrap, topics):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", "earliest")  # only used without a checkpoint
        .load()
    )


def read_records(spark, args, registry, name):
    registry.register(name)  # so the jobs can start in any order
    schemas = registry.writer_schemas(name)
    return (
        read_topics(spark, args.bootstrap, [ALL[name].topic])
        .select(codec.decode("value", name, schemas).alias("record"))
        .select("record.*")
    )


def message(name, schema_id, values):
    """A Kafka message (topic, key, value) as one struct column. values: field -> Column."""
    if name == "race_events":
        record = race_event_record(values.pop("kind"), values)
        key = record["replay_id"]
        fields = [record[f.name].alias(f.name) for f in record_fields(name)]
    else:
        key = values["replay_id"]
        if ALL[name].per_driver:
            key = F.concat(key, F.lit(":"), values["driver"])
        fields = [values[f.name].alias(f.name) for f in record_fields(name)]
    return F.struct(
        F.lit(ALL[name].topic).alias("topic"),
        key.cast("binary").alias("key"),
        codec.encode(F.struct(*fields), name, schema_id).alias("value"),
    )


def columns(df):
    return {name: F.col(name) for name in df.columns}


def explode_messages(df, messages):
    """One row -> one message per element of `messages` (a list of message() columns)."""
    return df.select(F.explode(F.array(*messages)).alias("m")).select("m.*")


def kafka_options(writer, bootstrap):
    return (
        writer.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("kafka.acks", "all")
        .option("kafka.enable.idempotence", "true")
        .option("kafka.linger.ms", "10")
    )


def wait(spark, *queries, report_every_s=10):
    """Blocks until a query fails or stops, logging where each micro-batch's time goes.

    The process then exits, failed, so Kubernetes restarts the whole driver.
    """
    last = {}
    while not spark.streams.awaitAnyTermination(report_every_s):
        for query in queries:
            progress = query.lastProgress
            if progress and progress["batchId"] != last.get(query.name):
                last[query.name] = progress["batchId"]
                summary = {"rows": progress["numInputRows"], **progress["durationMs"]}
                print(f"{query.name} batch {progress['batchId']}: {json.dumps(summary)}", flush=True)
    for query in queries:
        if query.exception():
            raise RuntimeError(f"{query.name} failed") from None
    raise RuntimeError("a query stopped")
