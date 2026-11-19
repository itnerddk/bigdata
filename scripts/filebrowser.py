from collections.abc import Generator
from pathlib import Path
from urllib.parse import unquote

import requests
from bs4 import BeautifulSoup


class HttpFileBrowser:
    def __init__(self, url):
        # base url must always have / at the end
        self.base_url = url.rstrip("/") + "/"
        self.directory = []

    def url(self, path):
        return self.base_url + "/".join(part.lstrip("/") for part in path)

    def ls(self, *path, exclude_href = ("../", "/"), exclude = ()) -> Generator[str]:
        response = requests.get(self.url(path or self.directory))
        response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")
        for link in soup.select("a"):
            href = link.get("href")

            if href in exclude_href:
                continue

            entry = unquote(href)

            if entry in exclude:
                continue

            yield entry

    def download(self, path: tuple, destination: Path, chunk_size: int = 8192):
        destination.parent.mkdir(parents=True, exist_ok=True)

        with destination.open("wb") as file:
            for chunk in self.stream(path, chunk_size):
                file.write(chunk)

    def stream(self, path: tuple, chunk_size: int = 8192):
        response = requests.get(self.url(path or self.directory), stream=True)
        response.raise_for_status()
        return response.iter_content(chunk_size)
