"""Stream job 2 (Architecture.md 4.7): race state -> recommendations and alerts."""
import json

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

from f1pit import codec
from f1pit import spark as sparks
from f1pit.events import race_events_as_events
from f1pit.models import Bundle
from f1pit.race_state import FEATURE_SCHEMA, RaceState
from f1pit.stream import common, store

FORGET_AFTER_MS = 6 * 60 * 60 * 1000
ALERT_SCHEMA = (
    "replay_id string, session_id string, ts_ms long, type string, "
    "drivers_affected array<string>, message string"
)


def make_update(profiles):
    def update(key, batches, state):
        if state.hasTimedOut:
            state.remove()
            return
        replay_id, session_id = key
        if state.exists:
            race = RaceState.from_bytes(bytes(state.get[0]), replay_id, session_id, profiles)
        else:
            race = RaceState(replay_id, session_id, profiles)

        for frame in batches:
            for kind, event in zip(frame["kind"], frame["event"]):
                race.add(kind, json.loads(event))
        rows, alerts = race.update()

        state.update((race.to_bytes(),))
        state.setTimeoutDuration(FORGET_AFTER_MS)
        out = [("features", json.dumps(r)) for r in rows] + [("alert", json.dumps(a)) for a in alerts]
        if out:
            yield pd.DataFrame(out, columns=["kind", "payload"])

    return update


def as_messages(output, bundle, schema_ids):
    """State output -> scored recommendations and alerts, as Kafka messages.

    Scoring is part of the streaming query, so Spark builds the MLlib plan once when the
    query starts. In foreachBatch it was built again in every micro-batch (about 0.33 s).
    """
    is_features = F.col("kind") == "features"
    parsed = output.select(
        "kind",
        F.when(is_features, F.from_json("payload", FEATURE_SCHEMA)).alias("f"),
        F.when(~is_features, F.from_json("payload", ALERT_SCHEMA)).alias("a"),
    ).select("kind", "a", "f.*")
    scored = bundle.score(parsed).select("*", "decision.*")

    recommendation = common.columns(scored)
    recommendation["ts"] = F.timestamp_millis("ts_ms")
    names = ("replay_id", "session_id", "type", "drivers_affected", "message")
    alert = {name: F.col("a")[name] for name in names}
    alert["ts"] = F.timestamp_millis(F.col("a")["ts_ms"])
    chosen = F.when(
        is_features, common.message("recommendations", schema_ids["recommendations"], recommendation)
    ).otherwise(common.message("alerts", schema_ids["alerts"], alert))
    return scored.select(chosen.alias("m")).select("m.*")


def main():
    parser = common.arguments(__doc__)
    parser.add_argument("--model", required=True, help="folder of one model version")
    parser.add_argument("--cassandra", help="contact points, e.g. cassandra-0.cassandra,cassandra-1.cassandra")
    args = parser.parse_args()

    spark = sparks.session("f1-job2-recommend", shuffle_partitions=args.shuffle_partitions)
    if args.cassandra:
        spark.conf.set("spark.cassandra.connection.host", args.cassandra)
        # R + W > N with RF=3: a read always sees the latest acknowledged write (Lecture 5)
        spark.conf.set("spark.cassandra.output.consistency.level", "QUORUM")
    bundle = Bundle(spark, args.model)
    registry = codec.Registry(args.registry)
    schema_ids = {name: registry.register(name) for name in ("recommendations", "alerts")}

    events = race_events_as_events(common.read_records(spark, args, registry, "race_events"))
    output = events.groupBy("replay_id", "session_id").applyInPandasWithState(
        make_update(bundle.profiles),
        outputStructType="kind string, payload string",
        stateStructType="data binary",
        outputMode="update",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
    )
    query = (
        common.kafka_options(as_messages(output, bundle, schema_ids).writeStream, args.bootstrap)
        .outputMode("update")
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=args.trigger or "500 milliseconds")
        .queryName("job2")
        .start()
    )
    queries = [query] + (store.start(spark, args, registry) if args.cassandra else [])
    common.wait(spark, *queries)


if __name__ == "__main__":
    main()
