"""Turns a meta.json into the identity of a session. No dependencies."""
import csv
import io
import pkgutil
from functools import lru_cache


@lru_cache(maxsize=None)
def calendar():
    # pkgutil, as the package may be imported from a zip (spark-submit --py-files)
    text = pkgutil.get_data("f1pit", "calendar.csv").decode()
    return {(int(r["year"]), r["event_name"]): int(r["round"]) for r in csv.DictReader(io.StringIO(text))}


def session_row(meta):
    info = meta["session_info"]
    if info["Name"] != "Race":
        raise ValueError(f"not a race: {info['Name']}")
    if not meta.get("t0_date"):
        raise ValueError("no t0_date")

    year = int(info["StartDate"][:4])
    event = info["Meeting"]["Name"]
    if (year, event) not in calendar():
        raise ValueError(f"{event} is not on the {year} calendar")
    round_number = calendar()[year, event]

    return {
        "session_id": f"{year}_{round_number:02d}_R",
        "t0": meta["t0_date"],
        "year": str(year),
        "round": str(round_number),
        "circuit_key": str(info["Meeting"]["Circuit"]["Key"]),
        "event_name": event,
    }
