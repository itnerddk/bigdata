import json
from pathlib import PurePosixPath

import click
from filebrowser import HttpFileBrowser
from hdfs.client import InsecureClient

SESSION_FILES = (
    "laps.csv",
    "weather.csv",
    "track_status.csv",
    "race_control_messages.csv",
    "session_status.csv",
    "results.csv",
)
TELEMETRY_DIRS = ("car_data/", "pos_data/")


def hdfs_write(client, stream, path, overwrite: bool = True):
    client.makedirs(PurePosixPath(path).parent.as_posix())

    with client.write(path, overwrite=overwrite) as output:
        for chunk in stream:
            output.write(chunk)


def wrong_session(meta: bytes, year: str, prix: str) -> str | None:
    """Why the folder doesn't hold the race it is named after, or None if it does."""
    info = json.loads(meta)["session_info"]
    actual_year = info["StartDate"][:4]
    actual_prix = info["Meeting"]["Name"].lower().replace(" ", "_")

    if (actual_year, actual_prix) != (year, prix):
        return f"contains {actual_year} {actual_prix}"
    return None


@click.command()
@click.option("--url", type=str, default="https://f1-data.vm1.itnerd.net/new/")
@click.option("--directory", type=str, default="races/")
@click.option("--hadoop_url", type=str, default="http://localhost:9870")
@click.option("--hadoop_user", type=str, default="hadoop")
@click.option(
    "--telemetry/--no-telemetry",
    default=True,
    help="also copy car_data/ and pos_data/ (~16 GB in total; the models only need timing)",
)
def main(url, directory, hadoop_url, hadoop_user, telemetry):
    browser = HttpFileBrowser(url)
    client = InsecureClient(hadoop_url, hadoop_user)

    for year in browser.ls():
        # the root also lists robots.txt and folders like new/
        if not year.rstrip("/").isdigit():
            continue

        for prix in browser.ls(year):
            path = (year, prix, "r/")
            target = PurePosixPath(directory, year, prix)

            # meta.json is written last, so a race that has it is complete: an interrupted run
            # continues where it stopped. With telemetry wanted, the race must also have it.
            done = client.status(str(target / "meta.json"), strict=False)
            if done and (not telemetry or client.status(str(target / "pos_data"), strict=False)):
                continue
            if done:  # copied before without telemetry: incomplete until meta.json is rewritten
                client.delete(str(target / "meta.json"))

            meta = b"".join(browser.stream((*path, "meta.json")))

            if reason := wrong_session(meta, year.rstrip("/"), prix.rstrip("/")):
                click.echo(f"skipping {year}{prix}: {reason}", err=True)
                continue

            for name in SESSION_FILES:
                hdfs_write(client, browser.stream((*path, name)), str(target / name))

            for folder in TELEMETRY_DIRS if telemetry else ():
                for racer in browser.ls(*path, folder):
                    hdfs_write(
                        client,
                        browser.stream((*path, folder, racer)),
                        str(target / folder / racer),
                    )

            # written last: a folder with a meta.json is a completely copied race
            hdfs_write(client, [meta], str(target / "meta.json"))


if __name__ == "__main__":
    main()
