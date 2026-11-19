from pathlib import Path, PurePosixPath

import click
from filebrowser import HttpFileBrowser
from hdfs.client import InsecureClient


def hdfs_write(client, stream, path, overwrite: bool = True):
    client.makedirs(PurePosixPath(path).parent.as_posix())

    with client.write(path, overwrite=overwrite) as output:
        for chunk in stream:
            output.write(chunk)


@click.command()
@click.option("--url", type=str, default="https://f1-data.vm1.itnerd.net/")
@click.option("--hadoop_url", type=str, default="http://localhost:9870")
@click.option("--hadoop_user", type=str, default="hadoop")
def main(url, hadoop_url, hadoop_user):
    browser = HttpFileBrowser(url)
    client = InsecureClient(hadoop_url, hadoop_user)

    for year in browser.ls(exclude=("robots.txt")):
        for prix in browser.ls(year):
            path = (year, prix, "r/")

            hdfs_write(
                client,
                browser.stream((*path, "weather.csv")),
                Path(f"weathers/{'/'.join(map(str, path))}/weather.csv"),
            )

            racer_path = (year, prix, "r/", "car_data/")
            for racer in browser.ls(racer_path):
                hdfs_write(
                    client,
                    browser.stream((*racer_path, f"{racer}.csv")),
                    Path(f"racers/{'/'.join(map(str, racer_path))}/{racer}.csv"),
                )


if __name__ == "__main__":
    main()
