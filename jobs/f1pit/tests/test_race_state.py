import copy
import json
import random

import pytest

from f1pit import emulator
from f1pit.race_state import RaceState

PROFILES = {"*": {"race_laps": 12, "pit_loss_s": 20.0}}


@pytest.fixture(scope="module")
def race_events(race_dir):
    """The fixture race as job 2 would receive it."""
    out = []
    for at, envelope in emulator.events(race_dir, "r"):
        kind, row = envelope["dataset"], envelope["row"]
        event = {"ts_ms": at}
        if kind in ("car", "pos"):
            continue
        if kind == "session":
            event["circuit_key"] = int(row["circuit_key"])
        elif kind == "laps":
            event.update(
                driver=row["DriverNumber"], lap_number=int(float(row["LapNumber"])),
                lap_time_ms=emulator.duration_ms(row["LapTime"]), stint=int(float(row["Stint"])),
                compound=row["Compound"], tyre_life=int(float(row["TyreLife"])),
                track_status=row["TrackStatus"],
                pit_in=bool(row["PitInTime"]), pit_out=bool(row["PitOutTime"]),
            )
        elif kind == "track_status":
            event["status"] = row["Status"]
        elif kind == "weather":
            event.update(rainfall=row["Rainfall"] == "True", track_temp=31.5, air_temp=20.1)
        elif kind == "race_control":
            event["message"] = row["Message"]
        out.append((kind, event))
        if kind == "laps":
            out.append(("car_telemetry", {
                "ts_ms": at, "driver": event["driver"], "lap_number": event["lap_number"],
                "top_speed": 300.0 + event["lap_number"],
            }))
    return out


def new_state():
    return RaceState("r", "2024_01_R", PROFILES)


def identify(row):
    return row["driver"], row["trigger"], row["ts_ms"]


def whole_race(events):
    state = new_state()
    for kind, event in events:
        state.add(kind, copy.deepcopy(event))
    return state.update()


def streamed(events, rng):
    """What a consumer that upserts ends up with."""
    state, final, alerts, position = new_state(), {}, {}, 0
    while position < len(events):
        step = rng.randint(1, 15)
        for kind, event in events[position:position + step]:
            state.add(kind, copy.deepcopy(event))
        position += step
        rows, found = state.update()
        final.update((identify(row), row) for row in rows)
        alerts.update(((a["type"], a["ts_ms"]), a) for a in found)
        state = RaceState.from_bytes(state.to_bytes(), "r", "2024_01_R", PROFILES)
    return final, alerts


def test_streaming_gives_the_same_rows_as_batch(race_events):
    expected = {identify(row): row for row in whole_race(race_events)[0]}
    for seed in range(15):
        assert streamed(race_events, random.Random(seed))[0] == expected, f"seed {seed}"


def interleave(events, rng):
    """Any order Kafka allows: in order per topic and key, arbitrary between them."""
    queues = {}
    for kind, event in events:
        queues.setdefault((kind, event.get("driver")), []).append((kind, event))
    waiting = [iter(queue) for queue in queues.values()]
    while waiting:
        queue = rng.choice(waiting)
        try:
            yield next(queue)
        except StopIteration:
            waiting.remove(queue)


def test_interleaving_of_topics_and_drivers_does_not_matter(race_events):
    rows, alerts = whole_race(race_events)
    for seed in range(50):
        rng = random.Random(seed)
        shuffled = list(interleave(race_events, rng))
        final, found = streamed(shuffled, rng)
        assert final == {identify(row): row for row in rows}, f"seed {seed}"
        assert found == {(a["type"], a["ts_ms"]): a for a in alerts}, f"seed {seed}"


def test_no_future_leak(race_events):
    everything = {identify(row): row for row in whole_race(race_events)[0]}
    for cut in sorted({event["ts_ms"] for _, event in race_events}):
        past = [(kind, event) for kind, event in race_events if event["ts_ms"] <= cut]
        for row in whole_race(past)[0]:
            assert row == everything[identify(row)]


def test_redelivery_emits_nothing(race_events):
    state = new_state()
    for kind, event in race_events:
        state.add(kind, copy.deepcopy(event))
    state.update()
    for kind, event in race_events:
        state.add(kind, json.loads(json.dumps(event)))
    assert state.update() == ([], [])


def test_recommends_first_then_refines(race_events):
    state = new_state()
    lap = next(event for kind, event in race_events if kind == "laps")
    telemetry = next(event for kind, event in race_events if kind == "car_telemetry")
    state.add("session", {"ts_ms": 0, "circuit_key": 63})
    state.add("laps", lap)
    first, = state.update()[0]
    state.add("car_telemetry", telemetry)
    second, = state.update()[0]
    assert not first["refined"] and second["refined"]
    assert identify(first) == identify(second)


def test_race_wide_events(race_events):
    rows, alerts = whole_race(race_events)
    assert {a["type"] for a in alerts} == {"SC_DEPLOYED", "RAIN_STARTED", "PIT_EXIT_CLOSED"}
    under_sc = [row for row in rows if row["trigger"] == "sc_deployed"]
    assert len(under_sc) == 4 and all(row["safety_car"] for row in under_sc)
    assert all(row["pit_loss_s"] == pytest.approx(11.0) for row in under_sc)


def test_flickering_rain_is_one_alert():
    state = new_state()
    state.add("session", {"ts_ms": 0, "circuit_key": 63})
    state.add("laps", {"ts_ms": 1000, "driver": "1", "lap_number": 1, "compound": "SOFT", "stint": 1})
    minute = 60 * 1000
    pattern = [False, True, False, True, True, False] + [False] * 10 + [True]
    for i, rain in enumerate(pattern):
        state.add("weather", {"ts_ms": i * minute, "rainfall": rain, "track_temp": 30.0, "air_temp": 20.0})
    _, alerts = state.update()
    assert [a["ts_ms"] // minute for a in alerts if a["type"] == "RAIN_STARTED"] == [1, 16]
