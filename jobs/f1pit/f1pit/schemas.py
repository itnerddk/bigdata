"""One definition per dataset and topic (Architecture.md 4.2).

The Spark expressions that standardize a dataset and its Avro schema are both generated from
these tables, so the two can't drift apart.

This module has no dependencies, so the emulator and Ingest can import it too.
"""
import json
from typing import NamedTuple, Optional, Tuple


class Field(NamedTuple):
    name: str
    type: str  # str, int, long, double, bool, timestamp, array, record (source = its dataset)
    source: Optional[str] = None  # FastF1 column
    required: bool = False
    # how the source string is converted, where the type alone doesn't say:
    #   offset   duration since t0 -> UTC timestamp
    #   duration duration -> milliseconds
    #   present  true if the column has a value
    #   compound tyre compound, unknown -> UNKNOWN
    convert: Optional[str] = None


class Dataset(NamedTuple):
    topic: str
    fields: Tuple[Field, ...]
    per_driver: bool
    partitions: int


# pandas writes durations as "0 days 01:01:37.489000", "0 days 00:00:00" or just "0 days"
DURATION_PATTERN = r"^(\d+) days(?: (\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?)?$"

INGEST_TOPIC = "f1.ingest"
DLQ_TOPIC = "f1.ingest.dlq"

# replay_id is added to the architecture's field lists: without it, two replays of one race
# share keys and state. Batch data uses replay_id = session_id.
IDS = (Field("replay_id", "str", required=True), Field("session_id", "str", required=True))
DRIVER = (Field("driver", "str", required=True),)

DATASETS = {
    "session": Dataset("f1.session", (
        Field("ts", "timestamp", "t0", True),
        Field("year", "int", "year", True),
        Field("round", "int", "round", True),
        Field("circuit_key", "int", "circuit_key", True),
        Field("event_name", "str", "event_name", True),
    ), False, 3),
    "car": Dataset("f1.car", (
        Field("ts", "timestamp", "Date", True),
        Field("speed", "double", "Speed", True),
        Field("rpm", "double", "RPM"),
        Field("gear", "int", "nGear"),
        Field("throttle", "double", "Throttle"),
        Field("brake", "bool", "Brake"),
        Field("drs", "int", "DRS"),
    ), True, 12),
    "pos": Dataset("f1.pos", (
        Field("ts", "timestamp", "Date", True),
        Field("x", "double", "X"),
        Field("y", "double", "Y"),
        Field("z", "double", "Z"),
        Field("status", "str", "Status"),
    ), True, 12),
    # IsPersonalBest, Deleted and DeletedReason are left out on purpose: they are filled in
    # after the lap ended, so they would leak the future.
    "laps": Dataset("f1.laps", (
        Field("lap_number", "int", "LapNumber", True),
        Field("ts", "timestamp", "Time", True, "offset"),
        Field("lap_start_ts", "timestamp", "LapStartTime", True, "offset"),
        Field("lap_time_ms", "long", "LapTime", convert="duration"),
        Field("sector1_ms", "long", "Sector1Time", convert="duration"),
        Field("sector2_ms", "long", "Sector2Time", convert="duration"),
        Field("sector3_ms", "long", "Sector3Time", convert="duration"),
        Field("speed_i1", "double", "SpeedI1"),
        Field("speed_i2", "double", "SpeedI2"),
        Field("speed_fl", "double", "SpeedFL"),
        Field("speed_st", "double", "SpeedST"),
        Field("compound", "str", "Compound", convert="compound"),
        Field("tyre_life", "int", "TyreLife"),
        Field("fresh_tyre", "bool", "FreshTyre"),
        Field("stint", "int", "Stint"),
        Field("position", "int", "Position"),
        Field("track_status", "str", "TrackStatus"),
        Field("is_accurate", "bool", "IsAccurate"),
        Field("pit_in", "bool", "PitInTime", convert="present"),
        Field("pit_out", "bool", "PitOutTime", convert="present"),
    ), True, 6),
    "track_status": Dataset("f1.track_status", (
        Field("ts", "timestamp", "Time", True, "offset"),
        Field("status", "str", "Status", True),
        Field("message", "str", "Message"),
    ), False, 3),
    "race_control": Dataset("f1.race_control", (
        Field("ts", "timestamp", "Time", True),  # named Time, but holds a UTC date
        Field("category", "str", "Category"),
        Field("message", "str", "Message", True),
        Field("flag", "str", "Flag"),
        Field("scope", "str", "Scope"),
        Field("sector", "int", "Sector"),
        Field("driver", "str", "RacingNumber"),
        Field("lap", "int", "Lap"),
    ), False, 3),
    "weather": Dataset("f1.weather", (
        Field("ts", "timestamp", "Time", True, "offset"),
        Field("air_temp", "double", "AirTemp"),
        Field("track_temp", "double", "TrackTemp"),
        Field("humidity", "double", "Humidity"),
        Field("pressure", "double", "Pressure"),
        Field("rainfall", "bool", "Rainfall"),
        Field("wind_speed", "double", "WindSpeed"),
        Field("wind_direction", "int", "WindDirection"),
    ), False, 3),
}
DERIVED = {
    "car_telemetry": Dataset("f1.car_telemetry", (
        Field("lap_number", "int", required=True),
        Field("ts", "timestamp", required=True),
        Field("n_samples", "int", required=True),
        Field("top_speed", "double"),
        Field("min_corner_speed_avg", "double"),
        Field("full_throttle_pct", "double"),
        Field("braking_pct", "double"),
        Field("lockup_count", "int"),
        Field("traction_index", "double"),
        Field("off_track_count", "int"),
    ), True, 6),
    "recommendations": Dataset("f1.recommendations", (
        Field("lap_number", "int", required=True),
        Field("ts", "timestamp", required=True),
        Field("trigger", "str", required=True),
        Field("refined", "bool", required=True),
        Field("action", "str", required=True),
        Field("pit_prob_k", "double", required=True),
        Field("laps_to_window", "int"),
        Field("degradation_s_per_lap", "double"),
        Field("degradation_vs_field", "double"),
        Field("rejoin_position", "int"),
        Field("rejoin_car_ahead", "str"),
        Field("rejoin_car_behind", "str"),
        Field("suggested_compound", "str"),
        Field("reason", "str"),
        Field("model_version", "str", required=True),
    ), True, 6),
    "alerts": Dataset("f1.alerts", (
        Field("ts", "timestamp", required=True),
        Field("type", "str", required=True),
        Field("drivers_affected", "array"),
        Field("message", "str"),
    ), False, 3),
}

# Everything job 2 needs, in one topic keyed by replay: job 2 reads 3 partitions instead of 24,
# and one race's events stay in the order they were produced. One optional field per kind
# holds the record, so the topic stays fully typed. Written by job 0 and job 1.
RACE_STATE_INPUTS = ("session", "laps", "track_status", "weather", "race_control", "car_telemetry")
DERIVED["race_events"] = Dataset("f1.race_events", (
    Field("kind", "str", required=True),
    Field("ts", "timestamp", required=True),
) + tuple(Field(kind, "record", kind) for kind in RACE_STATE_INPUTS), False, 3)

ALL = {**DATASETS, **DERIVED}


def record_fields(name):
    dataset = ALL[name]
    return IDS + (DRIVER if dataset.per_driver else ()) + dataset.fields


def nested_fields(name):
    """The fields of a record inside race_events: the ids are already in the envelope."""
    return tuple(f for f in record_fields(name) if f.name not in ("replay_id", "session_id"))


def avro_fields(fields):
    types = {
        "str": "string",
        "int": "int",
        "long": "long",
        "double": "double",
        "bool": "boolean",
        "timestamp": {"type": "long", "logicalType": "timestamp-millis"},
        "array": {"type": "array", "items": "string"},
    }
    out = []
    for field in fields:
        if field.type == "record":
            nested = avro_fields(nested_fields(field.source))
            kind = {"type": "record", "name": f"{field.source}_event", "fields": nested}
        else:
            kind = types[field.type]
        if field.required:
            out.append({"name": field.name, "type": kind})
        else:
            out.append({"name": field.name, "type": ["null", kind], "default": None})
    return out


def avro_schema(name):
    fields = avro_fields(record_fields(name))
    return json.dumps({"type": "record", "name": name, "namespace": "f1", "fields": fields})
