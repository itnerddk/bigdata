import argparse
import os
import shutil
import simplejson as json
import fastf1
from fastf1.req import RateLimitExceededError
from datetime import date, datetime, timedelta

DATA_PATH = "./data/"
QUARANTINE_PATH = "./data/_quarantine/"
MIN_RACE_LAPS = 100 # rows over all drivers. Spa 2021 (no real racing) has 60
CACHE_PATH = "./cache/"

# Helper for serializing some values, that cannot be serialized by default.
def json_serializer(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    raise TypeError(f"Type {type(value)} is not JSON serializable")

def enable_cache():
    # Enable cache
    if not os.path.isdir(CACHE_PATH):
        os.makedirs(CACHE_PATH)
    fastf1.Cache.enable_cache(CACHE_PATH)

# Returns why a session is unusable, or None if it is fine
def validate_session(session, event_name: str, identifier: str):
    actual = session.session_info["Meeting"]["Name"]
    if actual != event_name:
        return f"asked for {event_name}, got {actual}"
    if session.t0_date is None:
        return "no t0_date, so session times cannot be converted to UTC"
    if len(session.laps) < (MIN_RACE_LAPS if identifier == "R" else 1):
        return f"only {len(session.laps)} laps"
    for name in ("car_data", "pos_data"):
        data = getattr(session, name)
        if not data:
            return f"no {name}"
        missing = set(session.laps["DriverNumber"]) - set(data)
        if missing:
            return f"{name} is missing drivers {sorted(missing)}"
    return None

def quarantine(year: int, name: str, identifier: str, reason: str):
    path = QUARANTINE_PATH + str(year) + "/" + name + "/" + identifier.lower()
    os.makedirs(path, exist_ok=True)
    with open(path + "/reason.txt", "w") as f:
        f.write(reason + "\n")
    print("  quarantined: " + reason)

# Takes the round number, as FastF1 fuzzy-matches names ("Portuguese" 2024 gives the Japanese GP)
def download_session(year: int, round_number: int, event_name: str, identifier: str):

    name = event_name.lower().replace(" ", "_")
    final_path = DATA_PATH + str(year) + "/" + name + "/" + identifier.lower()

    # skip if data is complete. Folders from before laps were saved are downloaded again
    if os.path.isfile(final_path + "/laps.csv") and os.path.isfile(final_path + "/meta.json"):
        return

    # set session
    session = fastf1.get_session(year, round_number, identifier=identifier)

    res = {}

    # Get data
    try:
        session.load(laps=True, telemetry=True, messages=True, weather=True)
        reason = validate_session(session, event_name, identifier)
    except RateLimitExceededError:
        raise # not the session's fault: stop, and continue on the next run
    except Exception as error:
        reason = f"{type(error).__name__}: {error}"
    if reason:
        quarantine(year, name, identifier, reason)
        return

    # Write to a temporary folder, so an interrupted run never looks like a complete session
    data_path = final_path + ".tmp"
    shutil.rmtree(data_path, ignore_errors=True)
    os.makedirs(data_path)
    os.mkdir(data_path + "/car_data")
    os.mkdir(data_path + "/pos_data")

    res["year"] = year
    res["round"] = round_number
    res["name"] = session.name

    res["session_start_time"] = session.session_start_time

    res["t0_date"] = session.t0_date

    res["session_info"] = session.session_info

    res["drivers"] = session.drivers # Todo: Change to full driver object maybe?

    with open(data_path + "/session_status.csv", "w") as f:
        f.write(session.session_status.to_csv())
        f.close()

    with open(data_path + "/laps.csv", "w") as f:
        f.write(session.laps.to_csv())
        f.close()

    with open(data_path + "/track_status.csv", "w") as f:
        f.write(session.track_status.to_csv())
        f.close()

    while True:
        if len(session.car_data.items()) == 0:
            break
        data = session.car_data.popitem()
        with open(data_path + "/car_data/" + str(data[0]) + ".csv", "w") as f:
            f.write(data[1].to_csv())
            f.close()

    while True:
        if len(session.pos_data.items()) == 0:
            break
        data = session.pos_data.popitem()
        with open(data_path + "/pos_data/" + str(data[0]) + ".csv", "w") as f:
            f.write(data[1].to_csv())
            f.close()

    with open(data_path + "/race_control_messages.csv", "w") as f:
        f.write(session.race_control_messages.to_csv())
        f.close()

    with open(data_path + "/results.csv", "w") as f:
        f.write(session.results.to_csv())
        f.close()

    with open(data_path + "/weather.csv", "w") as f:
        f.write(session.weather_data.to_csv())
        f.close()

    with open(data_path + "/meta.json", "w") as file:
        file.write(json.dumps(res, indent=4, default=json_serializer, ignore_nan=True))
        file.close()

    if os.path.isdir(final_path):
        shutil.rmtree(final_path)
    os.rename(data_path, final_path)


def download_year(year: int):

    # get events
    events = fastf1.get_event_schedule(year, include_testing=False)

    for _, event in events.iterrows():
        print("Year: " + str(year) + " GP: " + event["EventName"] + " Identifier: R")
        download_session(year, int(event["RoundNumber"]), event["EventName"], 'R')

        print("Year: " + str(year) + " GP: " + event["EventName"] + " Identifier: Q")
        download_session(year, int(event["RoundNumber"]), event["EventName"], 'Q')


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("years", type=int, nargs="*", default=[2021], help="seasons to download, e.g. 2023 2024")
    args = parser.parse_args()

    enable_cache()

    for year in args.years:
        download_year(year)

    #download_session(2021, 4, 'Spanish Grand Prix', 'Q') # R = Race | Q = Qualifying