"""Spark <-> pandas conversion around TelemetryBuffer, for job 1 and curate."""
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

INPUT_COLUMNS = (
    "replay_id", "session_id", "driver", "kind", "ts_ms",
    "speed", "throttle", "brake", "off_track", "lap_number", "start_ms",
)
TELEMETRY_SCHEMA = (
    "replay_id string, session_id string, driver string, lap_number int, ts_ms long, "
    "n_samples int, top_speed double, min_corner_speed_avg double, full_throttle_pct double, "
    "braking_pct double, lockup_count int, traction_index double, off_track_count int"
)
OUTPUT_COLUMNS = [part.split()[0] for part in TELEMETRY_SCHEMA.split(", ")]


def telemetry_input(car, pos, laps):
    ids = ["replay_id", "session_id", "driver", F.unix_millis("ts").alias("ts_ms")]
    car = car.select(
        *ids, F.lit("car").alias("kind"),
        "speed",
        F.coalesce("throttle", F.lit(-1.0)).alias("throttle"),  # -1 = invalid
        F.coalesce(F.col("brake").cast("double"), F.lit(0.0)).alias("brake"),
    )
    pos = pos.select(
        *ids, F.lit("pos").alias("kind"),
        F.coalesce((F.col("status") == "OffTrack").cast("double"), F.lit(0.0)).alias("off_track"),
    )
    laps = laps.select(
        *ids, F.lit("lap").alias("kind"),
        F.col("lap_number").cast("double").alias("lap_number"),
        F.unix_millis("lap_start_ts").alias("start_ms"),
    )
    return car.unionByName(pos, True).unionByName(laps, True).select(*INPUT_COLUMNS)


def add_to_buffer(buffer, frame):
    car = frame[frame["kind"] == "car"]
    pos = frame[frame["kind"] == "pos"]
    laps = frame[frame["kind"] == "lap"]
    buffer.add(
        car[["ts_ms", "speed", "throttle", "brake"]].to_numpy(dtype=np.float64),
        pos[["ts_ms", "off_track"]].to_numpy(dtype=np.float64),
        list(zip(laps["lap_number"], laps["start_ms"], laps["ts_ms"])),
    )


def telemetry_frame(replay_id, session_id, driver, rows):
    ids = {"replay_id": replay_id, "session_id": session_id, "driver": driver}
    records = [[{**ids, **row}[column] for column in OUTPUT_COLUMNS] for row in rows]
    frame = pd.DataFrame(records, columns=OUTPUT_COLUMNS, dtype=object)
    # explicit types: an all-null column would otherwise reach Arrow as the null type
    for part in TELEMETRY_SCHEMA.split(", "):
        name, kind = part.split()
        if kind != "string":
            dtype = {"int": "Int32", "long": "int64", "double": "float64"}[kind]
            frame[name] = frame[name].astype(dtype)
    return frame
