import random

import numpy as np

from f1pit.telemetry import GIVE_UP_MS, TelemetryBuffer, summarize_lap

START = 1709391600000


def race():
    ts = START + np.arange(2000) * 250
    speed = 200 + 100 * np.sin(np.arange(2000) / 20)
    car = np.column_stack([ts, speed, np.full(2000, 100.0), speed < 120])
    pos = np.column_stack([ts + 40, np.arange(2000) % 700 < 3]).astype(float)
    laps = [(n + 1, START + n * 90000, START + (n + 1) * 90000) for n in range(5)]
    return car, pos, laps


def all_at_once():
    buffer = TelemetryBuffer()
    buffer.add(*race())
    return buffer.take(flush=True)


def test_result_does_not_depend_on_the_micro_batches():
    """As long as car and pos are less than GIVE_UP_MS apart."""
    car, pos, laps = race()
    for seed in range(20):
        rng, buffer, out = random.Random(seed), TelemetryBuffer(), []
        sent = [0, 0, 0]
        while sent != [len(car), len(pos), len(laps)]:
            parts = []
            for i, (items, step) in enumerate(((car, 300), (pos, 300), (laps, 2))):
                upto = min(len(items), sent[i] + rng.randint(0, step))
                if i < 2:
                    upto = max(sent[i], min(upto, sent[1 - i] + GIVE_UP_MS // 250 - 10))
                parts.append(items[sent[i]:upto])
                sent[i] = upto
            buffer.add(*parts)
            out += buffer.take()
            buffer = TelemetryBuffer.from_bytes(buffer.to_bytes())  # as after a restart
        out += buffer.take(flush=True)
        assert sorted(out, key=lambda row: row["lap_number"]) == all_at_once(), f"seed {seed}"


def test_redelivery_changes_nothing():
    car, pos, laps = race()
    buffer = TelemetryBuffer()
    buffer.add(np.concatenate([car, car]), np.concatenate([pos, pos]), laps + laps)
    assert buffer.take(flush=True) == all_at_once()
    buffer.add(car, pos, laps)
    assert buffer.take(flush=True) == []


def test_lap_waits_for_the_telemetry_to_reach_its_end():
    car, pos, laps = race()
    buffer = TelemetryBuffer()
    buffer.add(car[:359], pos[:359], laps[:1])  # ends just before the lap does
    assert buffer.take() == []
    buffer.add(car[359:362], pos[359:362], [])
    assert [row["lap_number"] for row in buffer.take()] == [1]


def test_missing_position_data_does_not_block_forever():
    car, _, laps = race()
    buffer = TelemetryBuffer()
    buffer.add(car[car[:, 0] <= laps[0][2] + GIVE_UP_MS], np.empty((0, 2)), laps[:1])
    row = buffer.take()[0]
    assert row["n_samples"] == 360 and row["off_track_count"] is None


def test_features_on_a_hand_made_lap():
    car = np.array([
        [0, 300, 100, 0],
        [250, 200, 0, 1],  # -400 km/h/s while braking: lock-up
        [500, 100, 0, 1],
        [750, 90, 50, 0],
        [1000, 100, 104, 0],  # 104 = invalid
    ], dtype=float)
    pos = np.array([[0, 0], [250, 1], [500, 1], [750, 0]], dtype=float)
    row = summarize_lap(car, pos)
    assert row["top_speed"] == 300
    assert row["min_corner_speed_avg"] == 90
    assert row["full_throttle_pct"] == 25
    assert row["braking_pct"] == 40
    assert row["lockup_count"] == 1
    assert row["traction_index"] == 80  # 40 km/h/s at half throttle
    assert row["off_track_count"] == 1
