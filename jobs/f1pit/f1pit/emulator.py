"""Live source emulator (Architecture.md 4.1): writes one race to stdout, as a live feed would.

One JSON line per source row, released in event-time order at `speed` times real time:

    python -m f1pit.emulator <race folder> --speed 10 | python -m f1pit.ingest

It only reads the clock columns, to know when to release a row. The values stay untouched.
"""
import argparse
import csv
import heapq
import json
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from f1pit.schemas import DURATION_PATTERN
from f1pit.sessions import session_row

DURATION = re.compile(DURATION_PATTERN)

# dataset: (file, clock column, the clock is a duration since t0)
SESSION_FILES = {
    "track_status": ("track_status.csv", "Time", True),
    "weather": ("weather.csv", "Time", True),
    "race_control": ("race_control_messages.csv", "Time", False),
    "laps": ("laps.csv", "Time", True),  # Time is the lap end: when the lap is known live
}


def date_ms(text):
    moment = datetime.fromisoformat(text).replace(tzinfo=timezone.utc)
    return round(moment.timestamp() * 1000)


def duration_ms(text):
    match = DURATION.match(text)
    if not match:
        return None
    days, hours, minutes, seconds, fraction = (part or "0" for part in match.groups())
    whole = ((int(days) * 24 + int(hours)) * 60 + int(minutes)) * 60 + int(seconds)
    return whole * 1000 + int(fraction.ljust(3, "0")[:3])


def read_rows(path):
    with open(path, newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            row.pop("", None)  # the pandas index is not source data
            yield row


def events(folder, replay_id=None):
    """Yields (event time in ms, envelope), sorted by event time."""
    folder = Path(folder)
    session = session_row(json.loads((folder / "meta.json").read_text(encoding="utf-8")))
    t0 = date_ms(session["t0"])
    ids = {
        "replay_id": replay_id or f"{session['session_id']}-{uuid.uuid4().hex[:8]}",
        "session_id": session["session_id"],
        "t0": session["t0"],
    }

    def envelope(dataset, row, driver=None):
        return {"dataset": dataset, **ids, "driver": driver, "row": row}

    timed = [(t0, envelope("session", session))]
    for dataset, (name, column, is_offset) in SESSION_FILES.items():
        for row in read_rows(folder / name):
            if is_offset:
                offset = duration_ms(row[column])
                at = t0 if offset is None else t0 + offset  # job 0 will send it to the DLQ
            else:
                at = date_ms(row[column])
            driver = row.get("DriverNumber") if dataset == "laps" else None
            timed.append((at, envelope(dataset, row, driver)))
    timed.sort(key=lambda event: event[0])

    def telemetry(dataset, path):
        # one file per driver, already in time order, so it is streamed rather than loaded
        for row in read_rows(path):
            yield date_ms(row["Date"]), envelope(dataset, row, path.stem)

    streams = [timed]
    for dataset in ("car", "pos"):
        for path in sorted(folder.glob(f"{dataset}_data/*.csv")):
            streams.append(telemetry(dataset, path))
    return heapq.merge(*streams, key=lambda event: event[0])


def race_start_ms(folder):
    meta = json.loads(Path(folder, "meta.json").read_text(encoding="utf-8"))
    return date_ms(meta["t0_date"]) + round((meta.get("session_start_time") or 0) * 1000)


def replay(stream, speed, out, start_ms=None, clock=time.monotonic, sleep=time.sleep):
    """Releases events on schedule. speed=0 means as fast as possible.

    Before start_ms, telemetry is skipped and everything else is released at once, so a demo
    needn't sit through the hour before the race.
    """
    origin = None
    for at, envelope in stream:
        if start_ms is not None and at < start_ms:
            if envelope["dataset"] in ("car", "pos"):
                continue
        elif speed:
            if origin is None:
                origin = (at, clock())
            # scheduled from the origin, so that delays don't add up
            delay = origin[1] + (at - origin[0]) / 1000 / speed - clock()
            if delay > 0:
                out.flush()
                sleep(delay)
        out.write(json.dumps(envelope, separators=(",", ":")) + "\n")
    out.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder")
    parser.add_argument("--speed", type=float, default=1.0, help="0 = as fast as possible")
    parser.add_argument("--replay-id", help="default: a new id for every run")
    parser.add_argument("--from-race-start", action="store_true", help="skip the pre-race telemetry")
    args = parser.parse_args()
    if args.speed < 0:
        parser.error("--speed can't be negative")

    start = race_start_ms(args.folder) if args.from_race_start else None
    try:
        replay(events(args.folder, args.replay_id), args.speed, sys.stdout, start)
    except BrokenPipeError:
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        sys.exit(1)


if __name__ == "__main__":
    main()
