"""Emulator + Ingest."""
import csv
import io
import json

from f1pit import emulator, ingest


def test_events_come_in_event_time_order(race_dir):
    times = [at for at, _ in emulator.events(race_dir, "r1")]
    assert times == sorted(times) and len(times) > 1000


def test_rows_are_passed_on_unchanged(race_dir):
    with open(race_dir / "laps.csv", newline="") as file:
        source = [{k: v for k, v in row.items() if k} for row in csv.DictReader(file)]
    sent = [e["row"] for _, e in emulator.events(race_dir, "r1") if e["dataset"] == "laps"]
    assert sorted(map(json.dumps, sent)) == sorted(map(json.dumps, source))


def test_laps_are_released_at_lap_end(race_dir):
    t0 = emulator.date_ms("2024-03-02T14:00:00.250000")
    for at, event in emulator.events(race_dir, "r1"):
        if event["dataset"] == "laps":
            assert at == t0 + emulator.duration_ms(event["row"]["Time"])


def test_session_and_replay_ids(race_dir):
    first = next(emulator.events(race_dir))[1]
    second = next(emulator.events(race_dir))[1]
    assert first["session_id"] == "2024_01_R"
    assert first["replay_id"] != second["replay_id"]


def test_durations():
    assert emulator.duration_ms("0 days") == 0
    assert emulator.duration_ms("0 days 01:01:37.489000") == 3697489
    assert emulator.duration_ms("0 days 00:00:07") == 7000
    assert emulator.duration_ms("1 days 00:00:00.4") == 86400400
    assert emulator.duration_ms("") is None


def test_replay_keeps_to_the_schedule():
    now, sleeps = [0.0], []

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += seconds

    stream = [(0, {"dataset": "car"}), (10000, {"dataset": "car"}), (30000, {"dataset": "car"})]
    emulator.replay(stream, 10, io.StringIO(), clock=lambda: now[0], sleep=sleep)
    assert sleeps == [1.0, 2.0]


def test_skipping_pre_race_drops_only_telemetry():
    out = io.StringIO()
    stream = [(0, {"dataset": "car"}), (1, {"dataset": "weather"}), (9, {"dataset": "car"})]
    emulator.replay(stream, 0, out, start_ms=5)
    assert [json.loads(line)["dataset"] for line in out.getvalue().splitlines()] == ["weather", "car"]


class FakeProducer:
    def __init__(self, error=None):
        self.error, self.sent, self.full_once = error, [], True

    def produce(self, topic, value, key, on_delivery):
        if self.full_once:
            self.full_once = False
            raise BufferError
        self.sent.append((topic, key, value))
        on_delivery(self.error, None)

    def poll(self, _timeout):
        pass

    def flush(self, _timeout):
        return 0


def test_ingest_sends_bytes_unchanged_and_keys_by_driver():
    line = b'{"replay_id":"r1","driver":"44",  "row":{"a":"1.0"}}'
    producer = FakeProducer()
    assert ingest.run([line + b"\n", b"not json\n"], producer) == (2, 0)
    assert producer.sent == [("f1.ingest", b"r1:44", line), ("f1.ingest", None, b"not json")]


def test_ingest_reports_failed_deliveries():
    assert ingest.run([b"{}\n"], FakeProducer(error="broker down")) == (1, 1)
