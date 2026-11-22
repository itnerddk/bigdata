"""What needs Spark: standardization and the Avro header."""
import io
import json
import struct

import fastavro
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from f1pit import codec, emulator
from f1pit.events import as_event, race_events_as_events
from f1pit.schemas import DATASETS, DLQ_TOPIC, RACE_STATE_INPUTS, avro_schema
from f1pit.standardize import ENVELOPE_SCHEMA, standardize
from f1pit.stream.job0_standardize import route

# > 255, to exercise the 4-byte id
IDS = {name: 300 + i for i, name in enumerate((*DATASETS, "race_events"))}
TOPICS = {name: f"f1.{name}" for name in IDS}


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[4]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def envelopes(race_dir):
    return [envelope for _, envelope in emulator.events(race_dir, "r1")]


def routed(spark, values):
    frame = spark.createDataFrame([(b"k", value) for value in values], "key binary, value binary")
    return route(frame, IDS).collect()


def test_every_dataset_standardizes_and_matches_the_emulators_clock(spark, race_dir):
    expected = {}
    rows = []
    for at, e in emulator.events(race_dir, "r1"):
        expected.setdefault(e["dataset"], []).append(at)
        rows.append((e["dataset"], e["replay_id"], e["session_id"], e["driver"], e["t0"], e["row"]))
    frame = spark.createDataFrame(rows, ENVELOPE_SCHEMA).cache()

    for name in DATASETS:
        valid, rejected = standardize(frame.where(F.col("dataset") == name), name)
        assert rejected.count() == 0, name
        times = sorted(r[0] for r in valid.select(F.unix_millis("ts")).collect())
        assert times == sorted(expected[name]), name


def test_job0_output_is_readable_by_an_independent_avro_library(spark, envelopes):
    out = routed(spark, [json.dumps(envelope).encode() for envelope in envelopes])
    to_race_events = sum(e["dataset"] in RACE_STATE_INPUTS for e in envelopes)
    assert len(out) == len(envelopes) + to_race_events
    by_topic = {topic: name for name, topic in TOPICS.items()}
    by_topic["f1.race_control"] = "race_control"
    by_topic["f1.track_status"] = "track_status"
    seen = set()
    for row in out:
        name = by_topic[row["topic"]]
        magic, schema_id = struct.unpack(">bI", bytes(row["value"][:5]))
        assert (magic, schema_id) == (0, IDS[name])
        body = io.BytesIO(bytes(row["value"][5:]))
        record = fastavro.schemaless_reader(body, fastavro.parse_schema(json.loads(avro_schema(name))))
        assert record["replay_id"] == "r1" and body.read() == b""
        if name == "race_events":
            assert record[record["kind"]]["ts"] == record["ts"]
            assert row["key"] == b"r1"
        seen.add(name)
    assert seen == set(IDS)


def test_job2_gets_the_same_events_as_curate(spark, envelopes):
    """Live, job 2 reads f1.race_events. In batch, curate reads the Standardized tables."""
    out = routed(spark, [json.dumps(e).encode() for e in envelopes if e["dataset"] != "car"])
    values = [(bytes(r["value"]),) for r in out if r["topic"] == "f1.race_events"]
    decoded = spark.createDataFrame(values, "value binary").select(
        codec.decode("value", "race_events", {IDS["race_events"]: avro_schema("race_events")}).alias("r")
    ).select("r.*")
    live = {tuple(r) for r in race_events_as_events(decoded).collect()}

    rows = [(e["dataset"], e["replay_id"], e["session_id"], e["driver"], e["t0"], e["row"]) for e in envelopes]
    frame = spark.createDataFrame(rows, ENVELOPE_SCHEMA)
    batch = set()
    for name in RACE_STATE_INPUTS:
        if name in DATASETS:
            valid, _ = standardize(frame.where(F.col("dataset") == name), name)
            batch |= {tuple(r) for r in as_event(valid, name).collect()}
    assert live == batch and len(live) > 50


def test_bad_messages_go_to_the_dlq_with_a_reason(spark, envelopes):
    lap = next(e for e in envelopes if e["dataset"] == "laps")
    cases = {
        b"not json": "not JSON",
        b"{}": "not JSON",
        json.dumps({**lap, "dataset": "tyres"}).encode(): "unknown dataset",
        json.dumps({**lap, "row": {**lap["row"], "Time": ""}}).encode(): "invalid ts",
        json.dumps({**lap, "row": {**lap["row"], "TyreLife": "old"}}).encode(): "invalid tyre_life",
        json.dumps({**lap, "driver": None}).encode(): "invalid driver",
    }
    out = routed(spark, list(cases))
    assert {row["topic"] for row in out} == {DLQ_TOPIC}
    for row in out:
        failure = json.loads(bytes(row["value"]))
        assert cases[failure["message"].encode()] in failure["error"]


def test_decode_reverses_encode(spark, envelopes):
    laps = [json.dumps(e).encode() for e in envelopes if e["dataset"] == "laps"]
    values = [(bytes(r["value"]),) for r in routed(spark, laps) if r["topic"] == "f1.laps"]
    out = spark.createDataFrame(values, "value binary")
    schemas = {IDS["laps"]: avro_schema("laps")}
    rows = out.select(codec.decode("value", "laps", schemas).alias("r")).select("r.*").collect()
    assert len(rows) == 48 and sum(row["pit_in"] for row in rows) == 4


def test_unknown_schema_id_fails_loudly(spark):
    frame = spark.createDataFrame([(codec.header(999) + b"xx",)], "value binary")
    with pytest.raises(Exception, match="unknown schema"):
        frame.select(codec.decode("value", "laps", {1: avro_schema("laps")})).collect()
