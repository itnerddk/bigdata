import os
import simplejson as json
import fastf1
from datetime import date, datetime, timedelta

DATA_PATH = "./data/"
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

def download_session(year: int, gp: str | int, identifier: str):

    data_path = DATA_PATH + str(year) + "/" + gp.lower().replace(" ", "_") + "/" + identifier.lower()

    # skip if data exists
    if os.path.isdir(data_path):
        return

    # Create dirs
    os.makedirs(data_path)
    os.mkdir(data_path + "/car_data")
    os.mkdir(data_path + "/pos_data")

    # set session
    session = fastf1.get_session(year, gp, identifier=identifier)

    res = {}

    # Get data
    session.load(laps=True, telemetry=True, messages=True, weather=True)

    res["name"] = session.name

    res["session_start_time"] = session.session_start_time

    res["t0_date"] = session.t0_date

    res["session_info"] = session.session_info

    res["drivers"] = session.drivers # Todo: Change to full driver object maybe?

    with open(data_path + "/session_status.csv", "w") as f:
        f.write(session.session_status.to_csv())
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


def download_year(year: int):

    # get events
    events = fastf1.get_event_schedule(2021, include_testing=False)

    for _, event in events.iterrows():
        print("Year: " + str(year) + " GP: " + event["EventName"] + " Identifier: R")
        download_session(year, event["EventName"], 'R')

        print("Year: " + str(year) + " GP: " + event["EventName"] + " Identifier: Q")
        download_session(year, event["EventName"], 'Q')
        


enable_cache()

download_year(2021)

#download_session(2021, 'Spanish Grand Prix', 'Q') # R = Race | Q = Qualifying