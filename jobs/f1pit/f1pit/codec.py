"""Avro with the Schema Registry's 5-byte header, which Spark doesn't handle (Architecture.md 4.3).

Header: one zero byte + the schema id as a 4-byte big-endian int.
"""
import json
import urllib.error
import urllib.request

from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro, to_avro

from f1pit.schemas import ALL, avro_schema

CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"


class Registry:
    def __init__(self, url):
        self.url = url.rstrip("/")

    def call(self, path, body=None):
        request = urllib.request.Request(
            self.url + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": CONTENT_TYPE},
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"schema registry {path}: {error.code} {error.read()}") from error

    def register(self, name):
        subject = f"{ALL[name].topic}-value"
        return self.call(f"/subjects/{subject}/versions", {"schema": avro_schema(name)})["id"]

    def writer_schemas(self, name):
        """Every version ever registered for the topic: older messages may still be in Kafka."""
        subject = f"{ALL[name].topic}-value"
        versions = self.call(f"/subjects/{subject}/versions")
        found = [self.call(f"/subjects/{subject}/versions/{version}") for version in versions]
        return {version["id"]: version["schema"] for version in found}


def header(schema_id):
    return b"\x00" + schema_id.to_bytes(4, "big")


def encode(record, name, schema_id):
    prefix = F.unhex(F.lit(header(schema_id).hex()))
    return F.concat(prefix, to_avro(record, avro_schema(name)))


def decode(value, name, schemas_by_id):
    reader = {"avroSchema": avro_schema(name), "mode": "FAILFAST"}
    prefix = F.hex(F.substring(value, 1, 5))
    body = F.expr(f"substring({value}, 6)")
    result = None
    for schema_id, writer in sorted(schemas_by_id.items()):
        matches = prefix == header(schema_id).hex().upper()
        decoded = from_avro(body, writer, reader)
        result = F.when(matches, decoded) if result is None else result.when(matches, decoded)
    # A schema registered after the job started: fail, so the restart picks it up.
    unknown = F.raise_error(F.concat(F.lit(f"{name}: unknown schema, header "), prefix))
    return result.otherwise(unknown)
