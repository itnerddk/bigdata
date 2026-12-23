"""Telemetry -> per-lap features. Used by the batch curate job and stream job 1.

Decided 2026-11-22: per-driver state instead of watermark + interval join. A watermark is
global per query, so replaying an older race next to a newer one lost all of the older one's
events. Here a lap is complete once *this driver's* telemetry has reached the lap end. That
works because one driver's samples are in order within their Kafka partition.

The features use single samples and differences between neighbours only. FastF1 advises
against interpolating or integrating this data.
"""
import json
import zlib

import numpy as np

CORNER_KMH = 150  # below this speed the car is in a slow corner
MIN_CORNER_SAMPLES = 2
FULL_THROTTLE = 99
INVALID_THROTTLE = 104
LOCKUP_KMH_PER_S = 250  # faster than an F1 car can brake, so a wheel has stopped
MAX_SAMPLE_GAP_MS = 1000  # don't compute a change across a hole in the data
MAX_LAP_MS = 10 * 60 * 1000  # a red-flagged lap only uses its last 10 minutes
BUFFER_MS = 20 * 60 * 1000  # telemetry kept while waiting for the lap event
# One of car/pos is this far past the lap end: stop waiting for the other. They are separate
# topics, so one can lag in a catch-up. Below that lag the result is independent of batching.
GIVE_UP_MS = 5 * 60 * 1000


def runs(mask):
    """Start and end indices of every run of True in a boolean array."""
    edges = np.diff(np.concatenate(([0], mask.astype(np.int8), [0])))
    return np.flatnonzero(edges == 1), np.flatnonzero(edges == -1)


def summarize_lap(car, pos):
    """car columns: ts_ms, speed, throttle, brake. pos columns: ts_ms, off_track."""
    result = {
        "n_samples": len(car),
        "top_speed": None,
        "min_corner_speed_avg": None,
        "full_throttle_pct": None,
        "braking_pct": None,
        "lockup_count": None,
        "traction_index": None,
        "off_track_count": None,
    }
    if len(pos):
        result["off_track_count"] = len(runs(pos[:, 1] == 1)[0])
    if not len(car):
        return result

    ts, speed, throttle, brake = car.T
    result["top_speed"] = float(speed.max())

    starts, ends = runs((speed > 0) & (speed < CORNER_KMH))
    minima = [speed[a:b].min() for a, b in zip(starts, ends) if b - a >= MIN_CORNER_SAMPLES]
    if minima:
        result["min_corner_speed_avg"] = float(np.mean(minima))

    valid = (throttle >= 0) & (throttle < INVALID_THROTTLE)
    if valid.any():
        result["full_throttle_pct"] = float(100 * np.mean(throttle[valid] >= FULL_THROTTLE))
    result["braking_pct"] = float(100 * np.mean(brake == 1))

    gap = np.diff(ts).astype(float)
    usable = (gap > 0) & (gap <= MAX_SAMPLE_GAP_MS)
    change = np.zeros(len(gap))
    change[usable] = np.diff(speed)[usable] * 1000 / gap[usable]  # km/h per second
    result["lockup_count"] = len(runs((brake[1:] == 1) & (change < -LOCKUP_KMH_PER_S))[0])

    exiting = usable & (speed[:-1] < CORNER_KMH) & valid[:-1] & (throttle[:-1] >= 20) & (change > 0)
    if exiting.any():
        result["traction_index"] = float(np.mean(change[exiting] / (throttle[:-1][exiting] / 100)))
    return result


def merge_samples(old, new):
    if not len(new):
        return old
    both = np.concatenate((old, new))
    _, first = np.unique(both[:, 0], return_index=True)  # sorts, and drops duplicate deliveries
    return both[first]


def between(samples, start, end):
    a, b = np.searchsorted(samples[:, 0], [start, end])
    return samples[a:b]


def last_ts(samples):
    return int(samples[-1, 0]) if len(samples) else 0


class TelemetryBuffer:
    """The state of one driver in one replay."""

    def __init__(self):
        self.car = np.empty((0, 4))
        self.pos = np.empty((0, 2))
        self.pending = {}  # lap number -> (start, end)
        self.done = set()
        self.done_until = 0

    def add(self, car, pos, laps):
        self.car = merge_samples(self.car, np.asarray(car, dtype=float).reshape(-1, 4))
        self.pos = merge_samples(self.pos, np.asarray(pos, dtype=float).reshape(-1, 2))
        for number, start, end in laps:
            if int(number) not in self.done:
                self.pending[int(number)] = (int(start), int(end))

    def complete(self, end):
        car, pos = last_ts(self.car), last_ts(self.pos)
        return (car >= end and pos >= end) or max(car, pos) >= end + GIVE_UP_MS

    def take(self, flush=False):
        """The features of every lap that is complete. flush: of every pending lap."""
        out = []
        for number in sorted(self.pending):
            start, end = self.pending[number]
            if not (flush or self.complete(end)):
                continue
            start = max(start, end - MAX_LAP_MS)
            features = summarize_lap(between(self.car, start, end), between(self.pos, start, end))
            out.append({"lap_number": number, "ts_ms": end, **features})
            del self.pending[number]
            self.done.add(number)
            self.done_until = max(self.done_until, end)
        self.trim()
        return out

    def trim(self):
        keep_from = max(self.done_until, max(last_ts(self.car), last_ts(self.pos)) - BUFFER_MS)
        if self.pending:
            keep_from = min(
                keep_from, min(max(s, e - MAX_LAP_MS) for s, e in self.pending.values())
            )
        self.car = self.car[np.searchsorted(self.car[:, 0], keep_from):]
        self.pos = self.pos[np.searchsorted(self.pos[:, 0], keep_from):]

    def to_bytes(self):
        header = json.dumps({
            "pending": self.pending,
            "done": sorted(self.done),
            "done_until": self.done_until,
            "car": len(self.car),
            "pos": len(self.pos),
        }).encode()
        body = header + b"\n" + self.car.tobytes() + self.pos.tobytes()
        return zlib.compress(body, 1)

    @classmethod
    def from_bytes(cls, blob):
        header, body = zlib.decompress(blob).split(b"\n", 1)
        saved = json.loads(header)
        state = cls()
        state.pending = {int(k): tuple(v) for k, v in saved["pending"].items()}
        state.done = set(saved["done"])
        state.done_until = saved["done_until"]
        values = np.frombuffer(body, dtype=float)
        split = saved["car"] * 4
        state.car = values[:split].reshape(-1, 4).copy()
        state.pos = values[split:].reshape(-1, 2).copy()
        return state
