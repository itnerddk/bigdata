"""Standardized -> Curated (Architecture.md 3.3).

Spark SQL builds the pit-loss table, stint baseline, labels and degradation samples. The
feature rows come from RaceState, the code job 2 runs live.
"""
import argparse
import json

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

from f1pit import config, lake
from f1pit import spark as sparks
from f1pit.events import RACE_STATE_INPUTS, as_event
from f1pit.race_state import FEATURE_SCHEMA, RaceState
from f1pit.schemas import record_fields
from f1pit.stream.frames import TELEMETRY_SCHEMA, add_to_buffer, telemetry_frame, telemetry_input
from f1pit.telemetry import TelemetryBuffer


def sql_list(values):
    return ", ".join(repr(value) for value in values)


TRAIN = sql_list(config.TRAIN_YEARS)
DRY = sql_list(config.DRY_COMPOUNDS)

# The learned tables use the training seasons only, so nothing leaks from the held-out ones.
RACE_LAPS = f"""
WITH per_race AS (
    SELECT s.circuit_key, s.session_id, MAX(l.lap_number) AS laps
    FROM laps l JOIN session s USING (session_id)
    WHERE s.year IN ({TRAIN})
    GROUP BY s.circuit_key, s.session_id
)
SELECT CAST(circuit_key AS STRING) AS circuit, CAST(MAX(laps) AS INT) AS race_laps
FROM per_race GROUP BY circuit_key
"""

# Pit loss: how much slower the in-lap is than the laps just before it, plus how much slower
# the out-lap is than the laps just after it. Comparing with the neighbours matters: against
# the race median, a drying race (Imola 2021) gave 48 s for a 28 s pit lane. Dry stops only.
PIT_LOSS = f"""
WITH timed AS (
    SELECT *,
        CASE WHEN track_status = '1' AND NOT pit_in AND NOT pit_out AND lap_number > 1
             THEN lap_time_ms END AS normal_ms
    FROM laps
),
around AS (
    SELECT *,
        AVG(normal_ms) OVER (PARTITION BY session_id, driver ORDER BY lap_number
                             RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS before_ms,
        AVG(normal_ms) OVER (PARTITION BY session_id, driver ORDER BY lap_number
                             RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING) AS after_ms
    FROM timed
),
stops AS (
    SELECT i.session_id,
           (i.lap_time_ms - i.before_ms + o.lap_time_ms - o.after_ms) / 1000 AS loss_s
    FROM around i
    JOIN around o ON o.session_id = i.session_id AND o.driver = i.driver
                 AND o.lap_number = i.lap_number + 1
    WHERE i.pit_in AND o.pit_out AND i.track_status = '1' AND o.track_status = '1'
      AND i.compound IN ({DRY}) AND o.compound IN ({DRY})
)
SELECT CAST(s.circuit_key AS STRING) AS circuit,
       percentile(p.loss_s, 0.5) AS pit_loss_s,
       COUNT(*) AS n_stops
FROM stops p JOIN session s USING (session_id)
WHERE p.loss_s BETWEEN 5 AND 60 AND s.year IN ({TRAIN})
GROUP BY s.circuit_key
HAVING COUNT(*) >= 5
"""

# The baseline to beat: how long a stint on this compound usually is at this track.
STINT_LENGTHS = f"""
WITH stints AS (
    SELECT CAST(s.circuit_key AS STRING) AS circuit, FIRST(l.compound) AS compound,
           COUNT(*) AS n_laps
    FROM laps l JOIN session s USING (session_id)
    WHERE s.year IN ({TRAIN}) AND l.stint IS NOT NULL
    GROUP BY s.circuit_key, l.session_id, l.driver, l.stint
    HAVING MAX(CAST(l.pit_in AS INT)) = 1  -- a stint that ended at the flag wasn't a pit decision
       AND MAX(CAST(l.track_status LIKE '%5%' AS INT)) = 0
)
SELECT COALESCE(circuit, '*') AS circuit, compound, percentile(n_laps, 0.5) AS median_laps
FROM stints
WHERE compound <> 'UNKNOWN'
GROUP BY GROUPING SETS ((circuit, compound), (compound))
"""

# Label: pits within k laps. Changing tyres under a red flag is not a pit decision.
# Unknown (null) when the driver retired before we could see whether they would have.
LABELS = f"""
WITH marked AS (
    SELECT session_id, driver, lap_number,
        CAST(pit_in AND NOT COALESCE(track_status LIKE '%5%', FALSE) AS INT) AS stop,
        MAX(lap_number) OVER (PARTITION BY session_id, driver) AS driver_last,
        MAX(lap_number) OVER (PARTITION BY session_id) AS race_last
    FROM laps
),
ahead AS (
    SELECT *, COALESCE(MAX(stop) OVER (
        PARTITION BY session_id, driver ORDER BY lap_number
        RANGE BETWEEN 1 FOLLOWING AND {config.PIT_HORIZON_LAPS} FOLLOWING
    ), 0) AS stops_soon
    FROM marked
)
SELECT session_id, driver, lap_number,
    CASE WHEN stops_soon = 1 THEN 1
         WHEN driver_last < race_last - 3
              AND driver_last - lap_number < {config.PIT_HORIZON_LAPS} THEN NULL
         ELSE 0 END AS pits_within_k
FROM ahead
"""

# How much slower (fuel-corrected) a lap is than the start of its stint, and how many laps later.
DEGRADATION = f"""
WITH in_stint AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY session_id, driver, stint ORDER BY lap_number) AS age
    FROM laps WHERE stint IS NOT NULL
),
clean AS (
    SELECT session_id, driver, stint, age, compound, ts,
        lap_time_ms / 1000 + {config.FUEL_S_PER_LAP} * lap_number AS corrected_s,
        ROW_NUMBER() OVER (PARTITION BY session_id, driver, stint ORDER BY lap_number) AS nth
    FROM in_stint
    WHERE is_accurate AND track_status = '1' AND NOT pit_in AND NOT pit_out
      AND lap_number > 1 AND lap_time_ms IS NOT NULL AND compound IN ({DRY})
),
stint_start AS (
    SELECT session_id, driver, stint,
           percentile(corrected_s, 0.5) AS start_s, AVG(age) AS start_age
    FROM clean WHERE nth <= 3
    GROUP BY session_id, driver, stint
    HAVING COUNT(*) = 3
),
temperature AS (
    SELECT session_id, percentile(track_temp, 0.5) AS track_temp FROM weather GROUP BY session_id
)
SELECT c.session_id, c.driver, s.year, CAST(s.circuit_key AS STRING) AS circuit, c.compound,
       CAST(c.age - b.start_age AS DOUBLE) AS laps_since_start,
       c.corrected_s - b.start_s AS loss_s,
       t.track_temp
FROM clean c
JOIN stint_start b USING (session_id, driver, stint)
JOIN session s ON s.session_id = c.session_id
JOIN temperature t ON t.session_id = c.session_id
WHERE c.nth > 3 AND ABS(c.corrected_s - b.start_s) <= 5
"""


def track_profiles(spark):
    laps = {r["circuit"]: r["race_laps"] for r in spark.sql(RACE_LAPS).collect()}
    loss = {r["circuit"]: r["pit_loss_s"] for r in spark.sql(PIT_LOSS).collect()}
    if not laps or not loss:
        raise SystemExit(f"curate: no races from the training seasons {config.TRAIN_YEARS}")
    typical_laps = sorted(laps.values())[len(laps) // 2]
    typical_loss = sorted(loss.values())[len(loss) // 2]
    profiles = {"*": {"race_laps": typical_laps, "pit_loss_s": typical_loss}}
    for circuit, count in laps.items():
        profiles[circuit] = {"race_laps": count, "pit_loss_s": loss.get(circuit, typical_loss)}
    return profiles


def feature_rows(events, profiles):
    schema = T._parse_datatype_string(FEATURE_SCHEMA)

    def compute(frame):
        state = RaceState(frame["replay_id"].iloc[0], frame["session_id"].iloc[0], profiles)
        for kind, event in zip(frame["kind"], frame["event"]):
            state.add(kind, json.loads(event))
        rows, _ = state.update()
        columns = schema.fieldNames()
        # object dtype, or pandas turns a nullable int into a float
        return pd.DataFrame([[row[c] for c in columns] for row in rows], columns=columns, dtype=object)

    return events.groupBy("replay_id").applyInPandas(compute, schema)


def lap_telemetry(car, pos, laps):
    def compute(frame):
        buffer = TelemetryBuffer()
        add_to_buffer(buffer, frame)
        return telemetry_frame(
            frame["replay_id"].iloc[0],
            frame["session_id"].iloc[0],
            frame["driver"].iloc[0],
            buffer.take(flush=True),
        )

    grouped = telemetry_input(car, pos, laps).groupBy("replay_id", "driver")
    output = grouped.applyInPandas(compute, TELEMETRY_SCHEMA)
    return output.withColumn("ts", F.timestamp_millis("ts_ms")).select(
        *[field.name for field in record_fields("car_telemetry")]
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake", required=True)
    parser.add_argument("--register", action="store_true")
    args = parser.parse_args()

    spark = sparks.session("f1-curate", hive=args.register)

    def save(df, table, partitions=()):
        lake.write(df, args.lake, "curated", table, partitions, args.register)
        return lake.read(spark, args.lake, "curated", table)

    inputs = {}
    for name in RACE_STATE_INPUTS:
        if name != "car_telemetry":
            inputs[name] = lake.read(spark, args.lake, "standardized", name).cache()
            inputs[name].createOrReplaceTempView(name)

    # Optional, so that the timing-only models can be built without 30 GB of telemetry.
    telemetry_paths = [lake.table_path(args.lake, "standardized", n) for n in ("car", "pos")]
    if all(lake.exists(spark, path) for path in telemetry_paths):
        car, pos = (spark.read.parquet(path) for path in telemetry_paths)
        inputs["car_telemetry"] = save(lap_telemetry(car, pos, inputs["laps"]), "car_telemetry")

    profiles = track_profiles(spark)
    save(
        spark.createDataFrame(
            [(c, int(p["race_laps"]), float(p["pit_loss_s"])) for c, p in profiles.items()],
            "circuit string, race_laps int, pit_loss_s double",
        ).coalesce(1),
        "track_profile",
    )
    save(spark.sql(STINT_LENGTHS).coalesce(1), "stint_baseline")
    save(spark.sql(DEGRADATION), "degradation_samples", ("year",))

    events = None
    for name, df in inputs.items():
        event = as_event(df, name)
        events = event if events is None else events.unionByName(event)

    rows = feature_rows(events, profiles).where("trigger = 'lap'")
    years = inputs["session"].select("session_id", "year", "round")
    training = (
        rows.join(spark.sql(LABELS), ["session_id", "driver", "lap_number"])
        .join(F.broadcast(years), "session_id")
    )
    saved = save(training, "lap_features", ("year", "round"))
    saved.groupBy("year").agg(
        F.countDistinct("session_id").alias("races"),
        F.count("*").alias("laps"),
        F.avg("pits_within_k").alias("positive_share"),
    ).orderBy("year").show()
    spark.stop()


if __name__ == "__main__":
    main()
