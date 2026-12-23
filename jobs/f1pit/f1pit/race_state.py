"""The state of one race, and the features of a recommendation at any moment in it.

Used by curate (a whole historical race at once) and stream job 2 (event by event).

Every feature is computed "as of" a timestamp, from events at or before it. That gives us:
  * no leakage: a training row can't see anything a live row couldn't;
  * no training/serving skew: it is the same code;
  * reproducibility: the result doesn't depend on how topics and drivers interleave. A late
    event makes update() re-emit the rows it changes, and the consumers upsert. Order within
    one key of one topic is required, which Kafka guarantees: if track status or weather were
    reordered, an SC or rain alert could be sent for the wrong moment, and can't be retracted.

Decided 2026-11-22: recommend at once from timing, refine when the lap's telemetry arrives.
That is the same re-emit mechanism.
"""
import bisect
import json
import statistics
import zlib
from functools import lru_cache

from f1pit import config

ACTIVE_MS = 4 * 60 * 1000  # no lap for this long: retired, not part of the rejoin projection
DEGRADATION_LAPS = 10
MIN_DEGRADATION_LAPS = 4
SLOW_LAP_S = 3.0
# The rain flag comes once a minute and flickers in drizzle (São Paulo 2024: 7 "rain started"
# alerts). Rain only counts as starting again after this long without any.
DRY_BEFORE_RAIN_MS = 10 * 60 * 1000  # this much off the stint's median is traffic or a mistake, not tyre wear

TELEMETRY_FEATURES = (
    "top_speed",
    "min_corner_speed_avg",
    "full_throttle_pct",
    "braking_pct",
    "lockup_count",
    "traction_index",
    "off_track_count",
)

FEATURE_SCHEMA = (
    "replay_id string, session_id string, driver string, lap_number int, ts_ms long, "
    "trigger string, circuit string, compound string, tyre_life int, stint_laps int, "
    "stops int, position int, laps_remaining int, race_progress double, pitting boolean, "
    "two_compounds boolean, safety_car boolean, vsc boolean, rainfall boolean, "
    "track_temp double, air_temp double, gap_ahead_s double, gap_behind_s double, "
    "degradation_s_per_lap double, degradation_vs_field double, pace_delta_s double, "
    "pit_loss_s double, rejoin_position int, rejoin_car_ahead string, rejoin_car_behind string, "
    "refined boolean, "
    + ", ".join(
        f"{name} {'int' if name.endswith('_count') else 'double'}" for name in TELEMETRY_FEATURES
    )
)


@lru_cache(maxsize=8192)
def theil_sen(points):
    """Median of all pairwise slopes: one odd lap doesn't move it, unlike least squares."""
    slopes = [
        (y2 - y1) / (x2 - x1)
        for i, (x1, y1) in enumerate(points)
        for x2, y2 in points[i + 1:]
        if x2 != x1
    ]
    return statistics.median(slopes) if slopes else None


def is_clean(lap):
    """A lap whose time says something about tyres. Only uses what is known at the lap end."""
    return bool(
        lap.get("lap_time_ms")
        and lap["lap_number"] > 1
        and not lap.get("pit_in")
        and not lap.get("pit_out")
        and lap.get("track_status") == config.TRACK_CLEAR
    )


def fuel_corrected(lap):
    return lap["lap_time_ms"] / 1000 + config.FUEL_S_PER_LAP * lap["lap_number"]


class RaceState:
    def __init__(self, replay_id, session_id, profiles):
        """profiles: circuit key -> {race_laps, pit_loss_s}, "*" for an unknown circuit."""
        self.replay_id = replay_id
        self.session_id = session_id
        self.profiles = profiles
        self.circuit = None
        self.laps = {}  # driver -> laps sorted by lap number
        self.telemetry = {}  # "driver:lap" -> features
        self.status = []  # [ts, code], sorted
        self.weather = []  # [ts, rainfall, track temp, air temp], sorted
        self.pit_exit_closed = []
        self.sent = {}  # output id -> fingerprint of what was last emitted
        self.dirty_from = None
        self.refresh = set()  # (driver, lap) whose telemetry arrived

    # ---- events

    def touch(self, ts):
        self.dirty_from = ts if self.dirty_from is None else min(self.dirty_from, ts)

    def add(self, kind, event):
        """Adding the same event twice changes nothing (Kafka is at-least-once)."""
        ts = event["ts_ms"]
        if kind == "session":
            if self.circuit != str(event["circuit_key"]):
                self.circuit = str(event["circuit_key"])
                self.touch(0)
        elif kind == "laps":
            laps = self.laps.setdefault(event["driver"], [])
            numbers = [lap["lap_number"] for lap in laps]
            i = bisect.bisect_left(numbers, event["lap_number"])
            if i < len(laps) and numbers[i] == event["lap_number"]:
                if laps[i] == event:
                    return
                laps[i] = event
            else:
                laps.insert(i, event)
            self.touch(ts)
        elif kind == "track_status":
            if [ts, event["status"]] not in self.status:
                bisect.insort(self.status, [ts, event["status"]])
                self.touch(ts)
        elif kind == "weather":
            if all(reading[0] != ts for reading in self.weather):
                self.weather.append([
                    ts, bool(event.get("rainfall")), event.get("track_temp"), event.get("air_temp")
                ])
                self.weather.sort(key=lambda reading: reading[0])
                self.touch(ts)
        elif kind == "race_control":
            if event["message"] == "PIT EXIT CLOSED" and ts not in self.pit_exit_closed:
                bisect.insort(self.pit_exit_closed, ts)
                self.touch(ts)
        elif kind == "car_telemetry":
            key = f"{event['driver']}:{event['lap_number']}"
            values = {name: event.get(name) for name in TELEMETRY_FEATURES}
            if self.telemetry.get(key) != values:
                self.telemetry[key] = values
                self.refresh.add((event["driver"], event["lap_number"]))
        else:
            raise ValueError(f"unknown event kind {kind}")

    # ---- the race as of a moment

    def laps_until(self, driver, ts):
        return [lap for lap in self.laps.get(driver, ()) if lap["ts_ms"] <= ts]

    def status_at(self, ts):
        current = config.TRACK_CLEAR
        for at, code in self.status:
            if at > ts:
                break
            current = code
        return current

    def weather_at(self, ts):
        current = [0, False, None, None]
        for reading in self.weather:
            if reading[0] > ts:
                break
            current = reading
        return current

    def profile(self):
        return self.profiles.get(self.circuit) or self.profiles["*"]

    @staticmethod
    def current_stint(laps):
        stint = laps[-1].get("stint")
        start = len(laps) - 1
        while start > 0 and laps[start - 1].get("stint") == stint:
            start -= 1
        return laps[start:]

    @staticmethod
    def degradation(stint):
        clean = [(lap["lap_number"], fuel_corrected(lap)) for lap in stint if is_clean(lap)]
        clean = clean[-DEGRADATION_LAPS:]
        if not clean:
            return None
        middle = statistics.median(time for _, time in clean)
        points = tuple(p for p in clean if abs(p[1] - middle) <= SLOW_LAP_S)
        return theil_sen(points) if len(points) >= MIN_DEGRADATION_LAPS else None

    def features(self, driver, ts, trigger):
        known = {name: self.laps_until(name, ts) for name in self.laps}
        own = known[driver]
        lap = own[-1]
        number = lap["lap_number"]
        stint = self.current_stint(own)
        profile = self.profile()
        status = self.status_at(ts)
        _, rain, track_temp, air_temp = self.weather_at(ts)

        # Gap = how long after the first car a driver finished their latest lap. It only needs
        # events up to ts, and also works for lapped cars.
        first_over_line = {}
        for laps in known.values():
            for other in laps:
                n = other["lap_number"]
                first_over_line[n] = min(first_over_line.get(n, other["ts_ms"]), other["ts_ms"])
        gaps = {}
        for name, laps in sorted(known.items()):
            if laps and (name == driver or ts - laps[-1]["ts_ms"] <= ACTIVE_MS):
                gaps[name] = (laps[-1]["ts_ms"] - first_over_line[laps[-1]["lap_number"]]) / 1000
        own_gap = gaps[driver]
        others = {name: gap for name, gap in gaps.items() if name != driver}
        ahead = [gap for gap in others.values() if gap <= own_gap]
        behind = [gap for gap in others.values() if gap > own_gap]

        pit_loss = profile["pit_loss_s"]
        if status == config.SAFETY_CAR:
            pit_loss *= config.SC_PIT_LOSS_FACTOR
        elif status in (config.VSC, config.VSC_ENDING):
            pit_loss *= config.VSC_PIT_LOSS_FACTOR
        projected = own_gap + pit_loss
        before = [(gap, name) for name, gap in others.items() if gap <= projected]
        after = [(gap, name) for name, gap in others.items() if gap > projected]

        degradation = self.degradation(stint)
        field = [self.degradation(self.current_stint(known[name])) for name in others]
        field = [rate for rate in field if rate is not None]

        pace = [fuel_corrected(x) for x in stint if is_clean(x)]
        used = {x.get("compound") for x in own}
        row = {
            "replay_id": self.replay_id,
            "session_id": self.session_id,
            "driver": driver,
            "lap_number": number,
            "ts_ms": ts,
            "trigger": trigger,
            "circuit": self.circuit or "*",
            "compound": lap.get("compound") or "UNKNOWN",
            "tyre_life": lap.get("tyre_life"),
            "stint_laps": len(stint),
            "stops": sum(
                1 for x in own
                if x.get("pit_in") and config.RED_FLAG not in (x.get("track_status") or "")
            ),
            "position": sum(
                1 for laps in known.values() for x in laps
                if x["lap_number"] == number and x["ts_ms"] <= lap["ts_ms"]
            ),
            "laps_remaining": max(0, profile["race_laps"] - number),
            "race_progress": min(1.0, number / profile["race_laps"]),
            "pitting": bool(lap.get("pit_in")),
            # the rule to use two dry compounds doesn't apply once wet tyres have been used
            "two_compounds": bool(used & set(config.WET_COMPOUNDS))
            or len(used & set(config.DRY_COMPOUNDS)) >= 2,
            "safety_car": status == config.SAFETY_CAR,
            "vsc": status in (config.VSC, config.VSC_ENDING),
            "rainfall": rain,
            "track_temp": track_temp,
            "air_temp": air_temp,
            "gap_ahead_s": own_gap - max(ahead) if ahead else None,
            "gap_behind_s": min(behind) - own_gap if behind else None,
            "degradation_s_per_lap": degradation,
            "degradation_vs_field": (
                degradation - statistics.median(field) if degradation is not None and field else None
            ),
            "pace_delta_s": pace[-1] - min(pace) if pace else None,
            "pit_loss_s": pit_loss,
            "rejoin_position": len(before) + 1,
            "rejoin_car_ahead": max(before)[1] if before else None,
            "rejoin_car_behind": min(after)[1] if after else None,
        }
        telemetry = self.telemetry.get(f"{driver}:{number}") if trigger == "lap" else None
        row["refined"] = telemetry is not None
        for name in TELEMETRY_FEATURES:
            row[name] = telemetry.get(name) if telemetry else None
        return row

    # ---- what to emit

    def race_wide_events(self):
        """(ts, alert type, whether it triggers new recommendations)."""
        found = []
        slowed = None
        for ts, code in self.status:
            now = {
                config.SAFETY_CAR: "SC",
                config.VSC: "VSC",
                config.VSC_ENDING: "VSC",
                config.RED_FLAG: "RED",
            }.get(code)
            if now != slowed:
                name = {"SC": "SC_DEPLOYED", "VSC": "VSC_DEPLOYED", "RED": "RED_FLAG"}.get(now)
                found.append((ts, name or "TRACK_CLEAR", True))
            slowed = now
        last_rain = None
        for ts, rain, _, _ in self.weather:
            if rain:
                if last_rain is None or ts - last_rain >= DRY_BEFORE_RAIN_MS:
                    found.append((ts, "RAIN_STARTED", True))
                last_rain = ts
        found.extend((ts, "PIT_EXIT_CLOSED", False) for ts in self.pit_exit_closed)
        return found

    def active_drivers(self, ts):
        active = []
        for driver in sorted(self.laps):
            laps = self.laps_until(driver, ts)
            if laps and ts - laps[-1]["ts_ms"] <= ACTIVE_MS:
                active.append(driver)
        return active

    def update(self):
        """(feature rows, alerts) that are new or have changed since the last call."""
        if self.circuit is None:
            return [], []  # the features depend on the track, so wait for the session event

        since, refresh = self.dirty_from, self.refresh
        self.dirty_from, self.refresh = None, set()
        rows, alerts = [], []

        for driver, laps in sorted(self.laps.items()):
            for lap in laps:
                changed = since is not None and lap["ts_ms"] >= since
                if changed or (driver, lap["lap_number"]) in refresh:
                    rows.append(self.features(driver, lap["ts_ms"], "lap"))

        if since is not None:
            for ts, kind, rescore in self.race_wide_events():
                if ts < since:
                    continue
                drivers = self.active_drivers(ts)
                if kind != "TRACK_CLEAR":
                    alerts.append(self.alert(ts, kind, drivers))
                if rescore:
                    rows.extend(self.features(driver, ts, kind.lower()) for driver in drivers)

        rows = [r for r in rows if self.is_new(f"r:{r['driver']}:{r['trigger']}:{r['ts_ms']}", r)]
        alerts = [a for a in alerts if self.is_new(f"a:{a['type']}:{a['ts_ms']}", a)]
        return rows, alerts

    def alert(self, ts, kind, drivers):
        texts = {
            "SC_DEPLOYED": "Safety car: a stop is cheap now",
            "VSC_DEPLOYED": "Virtual safety car: a stop is cheaper now",
            "RED_FLAG": "Red flag",
            "RAIN_STARTED": "Rain started: consider intermediates",
            "PIT_EXIT_CLOSED": "Pit exit closed",
        }
        return {
            "replay_id": self.replay_id,
            "session_id": self.session_id,
            "ts_ms": ts,
            "type": kind,
            "drivers_affected": drivers,
            "message": texts[kind],
        }

    def is_new(self, key, value):
        fingerprint = zlib.crc32(json.dumps(value, sort_keys=True).encode())
        if self.sent.get(key) == fingerprint:
            return False
        self.sent[key] = fingerprint
        return True

    # ---- checkpointing

    SAVED = ("circuit", "laps", "telemetry", "status", "weather", "pit_exit_closed", "sent")

    def to_bytes(self):
        saved = {name: getattr(self, name) for name in self.SAVED}
        return zlib.compress(json.dumps(saved).encode(), 1)

    @classmethod
    def from_bytes(cls, blob, replay_id, session_id, profiles):
        state = cls(replay_id, session_id, profiles)
        for name, value in json.loads(zlib.decompress(blob)).items():
            setattr(state, name, value)
        return state
