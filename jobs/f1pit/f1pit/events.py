"""The events job 2 and curate feed into RaceState: kind + the record as JSON.

Curate builds them from the Standardized tables, job 2 from f1.race_events. Both go through
event_json, so the race state gets identical input either way (a test checks this).
"""
from pyspark.sql import functions as F

from f1pit.schemas import RACE_STATE_INPUTS, nested_fields

SPARK_TYPES = {
    "str": "string", "int": "int", "long": "bigint", "double": "double",
    "bool": "boolean", "timestamp": "timestamp", "array": "array<string>",
}

__all__ = ["RACE_STATE_INPUTS", "as_event", "race_event_record", "race_events_as_events"]


def event_json(name, value):
    """value(field name) -> Column of that field."""
    fields = []
    for field in nested_fields(name):
        if field.name == "ts":
            fields.append(F.unix_millis(value("ts")).alias("ts_ms"))
        elif field.type == "timestamp":
            fields.append(F.unix_millis(value(field.name)).alias(f"{field.name}_ms"))
        else:
            fields.append(value(field.name).alias(field.name))
    return F.to_json(F.struct(*fields))


def as_event(df, name):
    return df.select(
        "replay_id", "session_id", F.lit(name).alias("kind"), event_json(name, F.col).alias("event")
    )


def race_events_as_events(df):
    """Decoded f1.race_events records -> the same columns as as_event."""
    event = None
    for kind in RACE_STATE_INPUTS:
        this = event_json(kind, lambda field, kind=kind: F.col(kind)[field])
        event = (F if event is None else event).when(F.col("kind") == kind, this)
    return df.select("replay_id", "session_id", "kind", event.alias("event"))


def struct_type(name):
    fields = ",".join(f"`{f.name}`:{SPARK_TYPES[f.type]}" for f in nested_fields(name))
    return f"struct<{fields}>"


def race_event_record(name, values):
    """values: field name -> Column, for a record of dataset `name`."""
    parts = {
        "replay_id": values["replay_id"],
        "session_id": values["session_id"],
        "kind": F.lit(name),
        "ts": values["ts"],
    }
    for kind in RACE_STATE_INPUTS:
        if kind == name:
            parts[kind] = F.struct(*[values[f.name].alias(f.name) for f in nested_fields(kind)])
        else:
            parts[kind] = F.lit(None).cast(struct_type(kind))
    return parts
