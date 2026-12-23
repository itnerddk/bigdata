"""Raw -> Standardized (Architecture.md 3.2).

Puts the CSV rows into the same envelope Ingest sends, then calls the same function as job 0.
"""
import argparse
import json

from pyspark.sql import functions as F

from f1pit import lake
from f1pit import spark as sparks
from f1pit.config import MIN_RACE_LAP_ROWS
from f1pit.schemas import DATASETS
from f1pit.sessions import session_row
from f1pit.standardize import standardize

FILES = {
    "laps": "laps.csv",
    "track_status": "track_status.csv",
    "race_control": "race_control_messages.csv",
    "weather": "weather.csv",
    "car": "car_data/*.csv",
    "pos": "pos_data/*.csv",
}


def find_sessions(spark, raw, layout):
    """One row per race. Returns (races, problems)."""
    found, problems = {}, []
    for path, text in spark.sparkContext.wholeTextFiles(f"{raw}/{layout}/meta.json").collect():
        folder = path.rsplit("/", 1)[0]
        try:
            row = session_row(json.loads(text))
        except (ValueError, KeyError, TypeError) as error:
            problems.append((folder, f"bad meta.json: {error}"))
            continue
        if row["session_id"] in found:
            # two folders holding one race would put it in training twice
            problems.append((folder, f"duplicate of {found[row['session_id']]['folder']}"))
            continue
        found[row["session_id"]] = {**row, "folder": folder}
    return list(found.values()), problems


def race_key(path):
    """year/event of a file, however deep it is below the event folder."""
    return F.regexp_extract(path, r"/(\d{4}/[^/]+)/", 1)


def envelopes(spark, races, dataset):
    rows = [
        (r["folder"], r["session_id"], r["t0"], int(r["year"]), int(r["round"])) for r in races
    ]
    known = spark.createDataFrame(
        rows, "folder string, sid string, t0 string, year int, round int"
    ).withColumn("race", race_key(F.concat("folder", F.lit("/")))).drop("folder")

    paths = [f"{r['folder']}/{FILES[dataset]}" for r in races]
    paths = [path for path in paths if lake.exists(spark, path)]
    if not paths:
        return None
    # enforceSchema=false: fail on a file with other columns instead of shifting the values
    raw = spark.read.csv(paths, header=True, enforceSchema=False, escape='"')
    source = [name for name in raw.columns if name != "_c0"]  # _c0 is the pandas index
    pairs = [part for name in source for part in (F.lit(name), F.col(f"`{name}`"))]

    file = F.expr("url_decode(replace(_metadata.file_path, '+', '%2B'))")
    if dataset == "laps":
        driver = F.col("DriverNumber")
    elif dataset in ("car", "pos"):
        driver = F.regexp_extract(file, r"/([^/]+)\.csv$", 1)
    else:
        driver = F.lit(None).cast("string")

    return (
        raw.select(F.create_map(*pairs).alias("row"), file.alias("file"), driver.alias("driver"))
        .withColumn("race", race_key(F.col("file")))
        .join(F.broadcast(known), "race")
        .select(
            F.lit(dataset).alias("dataset"),
            F.col("sid").alias("replay_id"),
            F.col("sid").alias("session_id"),
            "driver", "t0", "row", "year", "round",
        )
    )


def session_envelopes(spark, races):
    rows = []
    for race in races:
        values = {key: value for key, value in race.items() if key != "folder"}
        rows.append((
            "session", race["session_id"], race["session_id"], None, race["t0"], values,
            int(race["year"]), int(race["round"]),
        ))
    return spark.createDataFrame(
        rows,
        "dataset string, replay_id string, session_id string, driver string, t0 string, "
        "row map<string,string>, year int, round int",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", required=True)
    parser.add_argument("--lake", required=True)
    parser.add_argument("--layout", default="*/*", help="where meta.json is below --raw")
    parser.add_argument("--register", action="store_true", help="register in the Hive metastore")
    args = parser.parse_args()

    spark = sparks.session("f1-standardize", hive=args.register)
    races, problems = find_sessions(spark, args.raw.rstrip("/"), args.layout)

    complete = []
    for race in races:
        if lake.exists(spark, f"{race['folder']}/laps.csv"):
            complete.append(race)
        else:
            problems.append((race["folder"], "no laps.csv"))

    lap_rows = envelopes(spark, complete, "laps").cache()
    counts = {r["session_id"]: r["count"] for r in lap_rows.groupBy("session_id").count().collect()}
    races = []
    for race in complete:
        count = counts.get(race["session_id"], 0)
        if count < MIN_RACE_LAP_ROWS:
            problems.append((race["folder"], f"only {count} lap rows"))
        else:
            races.append(race)

    # written first, so the reasons are there even if a later dataset fails
    quarantine = lake.table_path(args.lake, "quarantine", "sessions")
    spark.createDataFrame(problems, "folder string, reason string").coalesce(1).write.mode(
        "overwrite"
    ).json(quarantine)

    for dataset in DATASETS:
        if dataset == "session":
            data = session_envelopes(spark, races)
        else:
            data = envelopes(spark, races, dataset)
        if data is None:
            print(f"standardize: no {dataset} files")
            continue

        valid, rejected = standardize(data, dataset)
        # year and round are partitions here. Only f1.session also has them as fields.
        partitioned = valid
        if dataset != "session":
            partitioned = valid.withColumn(
                "year", F.substring("session_id", 1, 4).cast("int")
            ).withColumn("round", F.substring("session_id", 6, 2).cast("int"))
        lake.write(partitioned, args.lake, "standardized", dataset, ("year", "round"), args.register)

        rejected_path = lake.table_path(args.lake, "quarantine", dataset)
        rejected.write.mode("overwrite").json(rejected_path)
        bad = spark.read.text(rejected_path).count()
        total = lake.read(spark, args.lake, "standardized", dataset).count()
        print(f"standardize: {dataset}: {total} rows in the table, {bad} rejected")

    print(f"standardize: {len(races)} races, {len(problems)} quarantined")
    spark.stop()


if __name__ == "__main__":
    main()
