from collections.abc import Generator
from pathlib import Path
from urllib.parse import unquote

import requests
from bs4 import BeautifulSoup


class HttpFileBrowser:
    def __init__(self, url):
        self.base_url = url.rstrip("/") + "/"
        self.directory: list[str] = []

    def url(self, path):
        return self.base_url + "".join(path)

    def ls(self, *path, exclude_href = ("../", "/"), exclude_html = ("Parent Directory",), exclude = ()) -> Generator[str]:
        response = requests.get(self.url(path or self.directory), timeout=60)
        response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")
        for link in soup.select("a"):
            href = unquote(link.get("href"))
            html = link.decode_contents().strip(" ")

            if href in exclude_href or href in exclude or html in exclude_html:
                continue

            yield href

    def download(self, path: tuple, destination: Path, chunk_size: int = 8192):
        destination.parent.mkdir(parents=True, exist_ok=True)

        with destination.open("wb") as file:
            for chunk in self.stream(path, chunk_size):
                file.write(chunk)

    def stream(self, path: tuple, chunk_size: int = 8192):
        response = requests.get(self.url(path or self.directory), stream=True, timeout=60)
        response.raise_for_status()
        return response.iter_content(chunk_size)
