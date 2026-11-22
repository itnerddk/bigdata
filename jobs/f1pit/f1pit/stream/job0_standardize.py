"""Stream job 0 (Architecture.md 4.5): f1.ingest -> standardize -> Avro, one topic per dataset."""
from pyspark.sql import functions as F

from f1pit import codec
from f1pit import spark as sparks
from f1pit.schemas import DATASETS, DLQ_TOPIC, INGEST_TOPIC, RACE_STATE_INPUTS
from f1pit.standardize import ENVELOPE_SCHEMA, error_column, typed_columns, typed_values, with_sources
from f1pit.stream import common


def route(messages, schema_ids):
    """One projection, so each micro-batch reads Kafka once however many datasets there are.

    Every valid message goes to its dataset's topic; those job 2 needs also go to
    f1.race_events. Invalid ones go to the DLQ only.
    """
    parsed = messages.select(
        F.col("key"),
        F.col("value"),
        F.from_json(F.col("value").cast("string"), ENVELOPE_SCHEMA).alias("envelope"),
    ).select("key", "value", "envelope.*")
    parsed = with_sources(parsed, DATASETS)

    error = None
    for name in DATASETS:
        this = F.col("dataset") == name
        error = (F if error is None else error).when(this, error_column(name))
    checked = parsed.withColumn("error", error.otherwise(F.lit("not JSON, or unknown dataset")))

    failure = F.to_json(F.struct(F.col("value").cast("string").alias("message"), "error"))
    out = F.when(
        F.col("error").isNotNull(),
        F.array(F.struct(
            F.lit(DLQ_TOPIC).alias("topic"), F.col("key"), failure.cast("binary").alias("value")
        )),
    )
    for name, dataset in DATASETS.items():
        values = typed_values(name)
        targets = [F.struct(
            F.lit(dataset.topic).alias("topic"),
            F.col("key"),  # as Ingest keyed it: replay, plus driver for per-driver data
            codec.encode(F.struct(*typed_columns(name)), name, schema_ids[name]).alias("value"),
        )]
        if name in RACE_STATE_INPUTS:
            targets.append(common.message(
                "race_events", schema_ids["race_events"], {**values, "kind": name}
            ))
        out = out.when(F.col("dataset") == name, F.array(*targets))

    return checked.select(F.explode(out).alias("m")).select("m.*")


def main():
    args = common.arguments(__doc__).parse_args()
    # Routing all seven datasets in one projection makes Spark's generated code for the whole
    # stage exceed the JVM's 64 KB method limit. Spark then falls back, but only after trying
    # to compile it again in every micro-batch, which cost about 0.4 s each (measured).
    spark = sparks.session(
        "f1-job0-standardize", shuffle_partitions=args.shuffle_partitions, whole_stage_codegen=False
    )
    registry = codec.Registry(args.registry)
    schema_ids = {name: registry.register(name) for name in (*DATASETS, "race_events")}

    messages = common.read_topics(spark, args.bootstrap, [INGEST_TOPIC])
    query = (
        common.kafka_options(route(messages, schema_ids).writeStream, args.bootstrap)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=args.trigger or "200 milliseconds")
        .queryName("job0")
        .start()
    )
    common.wait(spark, query)


if __name__ == "__main__":
    main()
