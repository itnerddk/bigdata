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
@click.option("--directory", type=str, default="races/")
@click.option("--hadoop_url", type=str, default="http://localhost:9870")
@click.option("--hadoop_user", type=str, default="hadoop")
def main(url, directory, hadoop_url, hadoop_user):
    browser = HttpFileBrowser(url)
    client = InsecureClient(hadoop_url, hadoop_user)

    for year in browser.ls(exclude=("robots.txt")):
        for prix in browser.ls(year):
            path = (year, prix, "r/")

            hdfs_write(
                client,
                browser.stream((*path, "meta.json")),
                Path(f"{directory}/{year}/{prix}/meta.json"),
            )

            hdfs_write(
                client,
                browser.stream((*path, "weather.csv")),
                Path(f"{directory}/{year}/{prix}/weather.csv"),
            )

            car_data = (year, prix, "r/", "car_data/")
            for racer in browser.ls(*car_data):
                hdfs_write(
                    client,
                    browser.stream((*car_data, racer)),
                    Path(f"{directory}/{year}/{prix}/car_data/{racer}"),
                )

            pos_data = (year, prix, "r/", "pos_data/")
            for racer in browser.ls(*pos_data):
                hdfs_write(
                    client,
                    browser.stream((*pos_data, racer)),
                    Path(f"{directory}/{year}/{prix}/pos_data/{racer}"),
                )


if __name__ == "__main__":
    main()
