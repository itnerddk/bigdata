"""Recommendations and alerts -> Cassandra (Architecture.md 4.8).

Separate streaming queries that read the output topics, started by job 2. Kafka gets the
recommendation first; the database write can't slow down the live path.

Every row is written with a Cassandra write timestamp derived from its event time. Cassandra
keeps the value with the highest write timestamp, so Spark's at-least-once retries, and a
refinement of an older lap arriving after a newer lap, can't overwrite newer state.
"""
from pyspark.sql import functions as F

from f1pit.schemas import record_fields
from f1pit.stream import common

KEYSPACE = "f1"
MAX_MICROS = 2 ** 62


def write(df, table, writetime):
    (
        df.withColumn("writetime", writetime)
        .write.format("org.apache.spark.sql.cassandra")
        .options(keyspace=KEYSPACE, table=table)
        .option("writetime", "writetime")
        .mode("append")
        .save()
    )


def event_micros():
    return F.unix_micros("ts")


def store_recommendations(batch, _batch_id):
    batch = batch.persist()
    try:
        columns = [f.name for f in record_fields("recommendations")]
        rows = batch.select(*columns)
        # a refinement has the same event time as the first version and must win over it
        newest = event_micros() + F.col("refined").cast("long")
        write(rows, "recommendations", newest)
        write(rows, "latest_by_replay", newest)
        # the replay's first message wins: smaller event time = larger write timestamp
        replays = rows.groupBy("replay_id", "session_id").agg(F.min("ts").alias("ts"))
        write(
            replays.select("replay_id", "session_id", F.col("ts").alias("first_seen")),
            "replays",
            F.lit(MAX_MICROS) - F.unix_micros("first_seen"),
        )
    finally:
        batch.unpersist()


def store_alerts(batch, _batch_id):
    columns = [f.name for f in record_fields("alerts")]
    write(batch.select(*columns), "alerts", event_micros())


def start(spark, args, registry):
    queries = []
    for name, sink in (("recommendations", store_recommendations), ("alerts", store_alerts)):
        records = common.read_records(spark, args, registry, name)
        queries.append(
            records.writeStream.foreachBatch(sink)
            .option("checkpointLocation", f"{args.checkpoint.rstrip('/')}-store-{name}")
            .trigger(processingTime="1 second")
            .queryName(f"store-{name}")
            .start()
        )
    return queries
