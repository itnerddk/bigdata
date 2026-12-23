"""Download every race from the group's data server, for local development.

Files that already exist are kept, so an interrupted run can simply be started again.

    python3 -I jobs/f1pit/tools/fetch_races.py jobs/f1pit/.data/raw              # timing only, 44 MB
    python3 -I jobs/f1pit/tools/fetch_races.py jobs/f1pit/.data/raw --telemetry  # + car/pos, ~16 GB
    python3 -I jobs/f1pit/tools/fetch_races.py jobs/f1pit/.data/raw --telemetry \
        --only 2024/são_paulo_grand_prix                                         # one race to replay
"""
import argparse
import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

BASE = "https://f1-data.vm1.itnerd.net/new/"
FILES = (
    "meta.json",
    "laps.csv",
    "weather.csv",
    "track_status.csv",
    "race_control_messages.csv",
    "results.csv",
    "session_status.csv",
)
TELEMETRY = ("car_data", "pos_data")


def get(path, retries=3):
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(BASE + path, timeout=120) as response:
                return response.read()
        except OSError:
            if attempt == retries - 1:
                raise
            time.sleep(2 ** attempt)


def children(path, folders):
    for href in re.findall(r'href="([^"]+)"', get(path).decode()):
        name = urllib.parse.unquote(href).rstrip("/")
        # names come from the server and become local paths, so accept plain names only
        if href.endswith("/") == folders and re.fullmatch(r"\w[\w.-]*", name) and name != "..":
            yield href, name


def race_files(year_href, event_href, telemetry):
    race = f"{year_href}{event_href}r/"
    files = [(race + name, name) for name in FILES]
    if telemetry:
        for folder in TELEMETRY:
            files += [(f"{race}{folder}/{href}", f"{folder}/{name}") for href, name in children(f"{race}{folder}/", False)]
    return files


def download(source, target):
    if target.exists():
        return None
    try:
        body = get(source)
    except OSError as error:
        return f"{source}: {error}"
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(target.suffix + ".part")
    partial.write_bytes(body)
    partial.rename(target)  # a file that exists is complete
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out")
    parser.add_argument("--telemetry", action="store_true")
    parser.add_argument("--parallel", type=int, default=4)
    parser.add_argument("--only", action="append", metavar="YEAR/EVENT", help="only these races")
    args = parser.parse_args()

    failed = []
    with ThreadPoolExecutor(args.parallel) as pool:
        for year_href, year in children("", True):
            for event_href, event in children(year_href, True):
                if args.only and f"{year}/{event}" not in args.only:
                    continue
                local = Path(args.out, year, event, "r")
                jobs = [
                    pool.submit(download, source, local / name)
                    for source, name in race_files(year_href, event_href, args.telemetry)
                ]
                failed += [job.result() for job in jobs if job.result()]
                print("finished", year, event, flush=True)
    print(f"{len(failed)} failed", *failed, sep="\n")


if __name__ == "__main__":
    main()
