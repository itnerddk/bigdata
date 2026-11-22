"""The standardize function shared by the batch job and stream job 0 (Architecture.md 4.5).

Both hand it the same envelope columns, where `row` is a map of the untouched source strings:

    dataset, replay_id, session_id, driver, t0, row

The SparkSession must run with spark.sql.session.timeZone=UTC (see spark.py).
"""
from pyspark.sql import functions as F

from f1pit.config import DRY_COMPOUNDS, WET_COMPOUNDS
from f1pit.schemas import DATASETS, DURATION_PATTERN, record_fields

ENVELOPE_SCHEMA = (
    "dataset string, replay_id string, session_id string, driver string, t0 string, "
    "row map<string,string>"
)

SPARK_TYPES = {
    "str": "string",
    "int": "int",
    "long": "long",
    "double": "double",
    "bool": "boolean",
    "timestamp": "timestamp",
}


def duration_ms(value):
    def part(i):
        return F.coalesce(F.regexp_extract(value, DURATION_PATTERN, i).cast("long"), F.lit(0))

    fraction = F.rpad(F.regexp_extract(value, DURATION_PATTERN, 5), 3, "0").cast("long")
    return F.when(
        value.rlike(DURATION_PATTERN),
        part(1) * 86400000 + part(2) * 3600000 + part(3) * 60000 + part(4) * 1000 + fraction,
    )


def with_sources(envelopes, datasets):
    """Pulls the source strings out of the map into columns of their own, in one projection.

    Without this step each expression repeats the map lookup, and the code Spark generates
    for one row grows past the JVM's 64 KB method limit.
    """
    names = sorted({f.source for d in datasets for f in DATASETS[d].fields if f.source})
    return envelopes.select(
        "*", *[F.trim(F.col("row")[name]).alias(f"src_{name}") for name in names]
    )


def source_value(field):
    value = F.col(f"src_{field.source}")
    return F.when(value != "", value)


def convert(field):
    if field.source is None:  # ids come from the envelope
        return F.col(field.name)

    value = source_value(field)
    if field.convert == "present":
        return value.isNotNull()
    if field.convert == "compound":
        known = list(DRY_COMPOUNDS + WET_COMPOUNDS)
        return F.when(value.isin(known), value).otherwise(F.lit("UNKNOWN"))
    text = F.col(f"src_{field.source}")  # the pattern already rejects an empty string
    if field.convert == "duration":
        return duration_ms(text)
    if field.convert == "offset":
        t0_ms = F.unix_millis(F.col("t0").cast("timestamp"))
        return F.timestamp_millis(t0_ms + duration_ms(text))
    if field.type in ("int", "long"):
        return value.cast("double").cast(SPARK_TYPES[field.type])  # pandas writes 4 as "4.0"
    return value.cast(SPARK_TYPES[field.type])


def typed_values(dataset):
    return {field.name: convert(field) for field in record_fields(dataset)}


def typed_columns(dataset):
    return [convert(field).alias(field.name) for field in record_fields(dataset)]


def error_column(dataset):
    """Why a message can't be standardized, or null if it can."""
    problems = []
    for field in record_fields(dataset):
        if field.required:
            problems.append(F.when(convert(field).isNull(), F.lit(f"missing or invalid {field.name}")))
        elif field.convert not in ("present", "compound"):
            # an empty optional value is fine, an unreadable one must not silently become null
            invalid = source_value(field).isNotNull() & convert(field).isNull()
            problems.append(F.when(invalid, F.lit(f"invalid {field.name}")))
    reason = F.concat_ws("; ", *problems)
    return F.when(reason != "", reason)


def standardize(envelopes, dataset):
    """Returns (valid rows, rejected envelopes with an `error` column)."""
    checked = with_sources(envelopes, [dataset]).withColumn("error", error_column(dataset))
    valid = checked.where(F.col("error").isNull()).select(*typed_columns(dataset))
    rejected = checked.where(F.col("error").isNotNull()).select(*envelopes.columns, "error")
    return valid, rejected
