import csv
import json
import random

import pytest

DRIVERS = ("1", "4", "16", "44")
LAP_S = 90
RACE_LAPS = 12


def duration(seconds):
    hours, rest = divmod(seconds, 3600)
    minutes, seconds = divmod(rest, 60)
    return f"0 days {int(hours):02d}:{int(minutes):02d}:{seconds:09.6f}"


def write_csv(path, rows):
    with open(path, "w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=[""] + list(rows[0]))
        writer.writeheader()
        for i, row in enumerate(rows):
            writer.writerow({"": i, **row})


@pytest.fixture(scope="session")
def race_dir(tmp_path_factory):
    """A small made-up race in the Raw layout, with a stop, a safety car and rain."""
    folder = tmp_path_factory.mktemp("race")
    rng = random.Random(7)
    meta = {
        "t0_date": "2024-03-02T14:00:00.250000",
        "session_start_time": 60.0,
        "session_info": {
            "Name": "Race",
            "StartDate": "2024-03-02T18:00:00",
            "Meeting": {"Name": "Bahrain Grand Prix", "Circuit": {"Key": 63}},
        },
    }
    (folder / "meta.json").write_text(json.dumps(meta))

    laps = []
    for index, driver in enumerate(DRIVERS):
        end = 60.0 + index
        pit_lap = 5 + index
        for number in range(1, RACE_LAPS + 1):
            start = end
            pitting = number == pit_lap
            time = LAP_S + index * 0.3 + number * 0.05 + rng.random() + (12 if pitting else 0)
            end = start + time
            second_stint = number > pit_lap
            laps.append({
                "Time": duration(end), "DriverNumber": driver, "LapTime": duration(time),
                "LapNumber": f"{number}.0", "Stint": "2.0" if second_stint else "1.0",
                "PitOutTime": duration(start) if number == pit_lap + 1 else "",
                "PitInTime": duration(end) if pitting else "",
                "Sector1Time": "", "Sector2Time": "", "Sector3Time": "",
                "SpeedI1": "230.0", "SpeedI2": "", "SpeedFL": "", "SpeedST": "290.0",
                "Compound": "HARD" if second_stint else "MEDIUM",
                "TyreLife": f"{number - pit_lap if second_stint else number}.0",
                "FreshTyre": "True", "LapStartTime": duration(start), "TrackStatus": "1",
                "Position": f"{index + 1}.0", "IsAccurate": str(number > 1),
            })
    write_csv(folder / "laps.csv", laps)
    write_csv(folder / "track_status.csv", [
        {"Time": "0 days", "Status": "1", "Message": "AllClear"},
        {"Time": duration(520), "Status": "4", "Message": "SCDeployed"},
        {"Time": duration(700), "Status": "1", "Message": "AllClear"},
    ])
    write_csv(folder / "weather.csv", [
        {
            "Time": duration(minute * 60 + 5), "AirTemp": "20.1", "Humidity": "50.0",
            "Pressure": "1012.0", "Rainfall": str(minute >= 14), "TrackTemp": "31.5",
            "WindDirection": "180", "WindSpeed": "1.2",
        }
        for minute in range(19)
    ])
    write_csv(folder / "race_control_messages.csv", [{
        "Time": "2024-03-02 14:10:00", "Category": "Other", "Message": "PIT EXIT CLOSED",
        "Flag": "", "Scope": "", "Sector": "", "RacingNumber": "", "Lap": "6",
    }])

    for kind in ("car_data", "pos_data"):
        (folder / kind).mkdir()
        for driver in DRIVERS:
            rows = []
            for second in range(55, 400):  # enough for the first three laps
                date = f"2024-03-02 14:{second // 60:02d}:{second % 60:02d}.500"
                if kind == "car_data":
                    slow = second % 30 < 5
                    rows.append({
                        "Date": date, "Speed": "110.0" if slow else "280.0", "RPM": "10500.0",
                        "nGear": "3" if slow else "8", "Throttle": "40.0" if slow else "100.0",
                        "Brake": str(second % 30 == 29), "DRS": "0",
                    })
                else:
                    rows.append({"Date": date, "X": "1.0", "Y": "2.0", "Z": "3.0", "Status": "OnTrack"})
            write_csv(folder / kind / f"{driver}.csv", rows)
    return folder
