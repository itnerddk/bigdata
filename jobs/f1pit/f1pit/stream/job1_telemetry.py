"""Stream job 1 (Architecture.md 4.6): car + pos + laps -> per-lap car telemetry."""
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

from f1pit import codec
from f1pit import spark as sparks
from f1pit.stream import common, frames
from f1pit.telemetry import TelemetryBuffer

FLUSH_AFTER_MS = 30 * 1000  # silent driver: emit what we have (end of race, retirement)
FORGET_AFTER_MS = 6 * 60 * 60 * 1000


def update(key, batches, state):
    replay_id, session_id, driver = key
    buffer = TelemetryBuffer.from_bytes(bytes(state.get[0])) if state.exists else TelemetryBuffer()

    if state.hasTimedOut:
        if not buffer.pending:
            state.remove()
            return
        rows = buffer.take(flush=True)
    else:
        for frame in batches:
            frames.add_to_buffer(buffer, frame)
        rows = buffer.take()

    state.update((buffer.to_bytes(),))
    state.setTimeoutDuration(FLUSH_AFTER_MS if buffer.pending else FORGET_AFTER_MS)
    if rows:
        yield frames.telemetry_frame(replay_id, session_id, driver, rows)


def main():
    args = common.arguments(__doc__).parse_args()
    spark = sparks.session("f1-job1-telemetry", shuffle_partitions=args.shuffle_partitions)
    registry = codec.Registry(args.registry)
    schema_ids = {name: registry.register(name) for name in ("car_telemetry", "race_events")}

    car, pos, laps = (common.read_records(spark, args, registry, n) for n in ("car", "pos", "laps"))
    laps_features = (
        frames.telemetry_input(car, pos, laps)
        .groupBy("replay_id", "session_id", "driver")
        .applyInPandasWithState(
            update,
            outputStructType=frames.TELEMETRY_SCHEMA,
            stateStructType="data binary",
            outputMode="update",
            timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
        )
        .withColumn("ts", F.timestamp_millis("ts_ms"))
    )
    values = common.columns(laps_features)
    messages = common.explode_messages(laps_features, [
        common.message("car_telemetry", schema_ids["car_telemetry"], dict(values)),
        common.message("race_events", schema_ids["race_events"], {**values, "kind": "car_telemetry"}),
    ])
    query = (
        common.kafka_options(messages.writeStream, args.bootstrap)
        .outputMode("update")
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=args.trigger or "500 milliseconds")
        .queryName("job1")
        .start()
    )
    common.wait(spark, query)


if __name__ == "__main__":
    main()
