import json
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO

SILVER = "silver.php_vacancies"
ANSWERS = "gold.vacancy_answers"
ANSWER_SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    *(pa.field(name, pa.string(), nullable=False)
      for name in ("grade", "work_format", "model", "answered_at")),
])


class LocalFileIO(PyArrowFileIO):
    """Resolve Windows file URIs from the homework 6 Iceberg catalog."""

    @staticmethod
    def parse_location(location, properties=None):
        uri = urlsplit(location)
        if uri.scheme == "file" and not uri.netloc:
            return "file", "", Path(url2pathname(uri.path)).as_posix()
        return PyArrowFileIO.parse_location(location, properties or {})

    def new_input(self, location):
        original = self.properties.get("archive.original-root")
        if original and location.startswith(original + "/"):
            location = self.properties["archive.extracted-root"] + location.removeprefix(original)
        return super().new_input(location)


def open_catalog(root):
    root = root.resolve()
    if not (root / "catalog.sqlite").is_file():
        raise FileNotFoundError(root / "catalog.sqlite")
    properties = {
        "uri": f"sqlite:///{(root / 'catalog.sqlite').as_posix()}",
        "warehouse": (root / "warehouse").as_uri(),
        "py-io-impl": "lake.LocalFileIO",
    }
    archive = root / "archive.json"
    if archive.is_file():
        properties["archive.original-root"] = json.loads(
            archive.read_text(encoding="utf-8"))["original_root"]
        properties["archive.extracted-root"] = root.as_uri()
    return SqlCatalog("local", **properties)


def read_answers(root, table=ANSWERS):
    return open_catalog(root).load_table(table).scan().to_arrow().to_pylist()
