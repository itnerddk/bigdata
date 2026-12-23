"""Backend for the strategists' dashboard (Architecture.md 4.11).

Live: one Kafka consumer reads f1.recommendations and f1.alerts and pushes every message over
WebSocket to the clients watching that replay. No polling.
History: a client that connects mid-race gets the current state and history from Cassandra.

Configuration (environment): KAFKA, REGISTRY, CASSANDRA (comma-separated contact points).
"""
import asyncio
import io
import json
import os
import struct
import threading
import urllib.request
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import fastavro
from cassandra.cluster import Cluster
from cassandra.query import dict_factory
from confluent_kafka import OFFSET_END, Consumer, TopicPartition
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

KAFKA = os.environ.get("KAFKA", "kafka:9092")
REGISTRY = os.environ.get("REGISTRY", "http://registry:8081")
CASSANDRA = os.environ.get("CASSANDRA", "cassandra").split(",")
TOPICS = {"f1.recommendations": "recommendation", "f1.alerts": "alert"}
HISTORY_ROWS = 200


class Avro:
    """Decodes Schema Registry framed Avro: zero byte, 4-byte schema id, body."""

    def __init__(self, url):
        self.url = url.rstrip("/")
        self.schemas = {}

    def decode(self, value):
        magic, schema_id = struct.unpack(">bI", value[:5])
        if magic != 0:
            raise ValueError("not Schema Registry Avro")
        if schema_id not in self.schemas:
            with urllib.request.urlopen(f"{self.url}/schemas/ids/{schema_id}", timeout=10) as r:
                self.schemas[schema_id] = fastavro.parse_schema(json.loads(json.load(r)["schema"]))
        return fastavro.schemaless_reader(io.BytesIO(value[5:]), self.schemas[schema_id])


def plain(record):
    """JSON-friendly copy: timestamps as epoch milliseconds."""
    out = {}
    for key, value in record.items():
        if isinstance(value, datetime):
            value = int(value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp() * 1000)
        out[key] = value
    return out


class Hub:
    """WebSockets by replay. Kafka messages arrive on a thread and are handed to the event loop."""

    def __init__(self):
        self.clients = {}
        self.loop = None

    def add(self, replay_id, socket):
        self.clients.setdefault(replay_id, set()).add(socket)

    def remove(self, replay_id, socket):
        self.clients.get(replay_id, set()).discard(socket)

    def publish(self, message):
        asyncio.run_coroutine_threadsafe(self.send(message), self.loop)

    async def send(self, message):
        for socket in list(self.clients.get(message["data"]["replay_id"], ())):
            try:
                await socket.send_json(message)
            except Exception:  # a client that went away
                self.remove(message["data"]["replay_id"], socket)


def consume(hub, stop):
    """Every backend instance needs every message, so: no consumer group offsets, start at the end."""
    avro = Avro(REGISTRY)
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": "dashboard", "enable.auto.commit": False})
    metadata = consumer.list_topics(timeout=30)
    consumer.assign([
        TopicPartition(topic, partition, OFFSET_END)
        for topic in TOPICS
        for partition in metadata.topics[topic].partitions
    ])
    while not stop.is_set():
        message = consumer.poll(0.5)
        if message is None or message.error():
            continue
        try:
            record = plain(avro.decode(message.value()))
        except Exception as error:  # one bad message must not stop the live view
            print("dashboard: skipped a message:", error, flush=True)
            continue
        hub.publish({"type": TOPICS[message.topic()], "data": record})
    consumer.close()


hub = Hub()
database = {}


@asynccontextmanager
async def lifespan(_app):
    hub.loop = asyncio.get_running_loop()
    session = Cluster(CASSANDRA).connect("f1")
    session.row_factory = dict_factory
    database["session"] = session
    stop = threading.Event()
    thread = threading.Thread(target=consume, args=(hub, stop), daemon=True)
    thread.start()
    yield
    stop.set()
    thread.join(5)
    session.cluster.shutdown()


app = FastAPI(lifespan=lifespan)
app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")


def query(cql, *args):
    return [plain(row) for row in database["session"].execute(cql, args)]


@app.get("/")
def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/api/replays")
def replays():
    return sorted(query("SELECT * FROM replays"), key=lambda r: -r["first_seen"])


@app.get("/api/replays/{replay_id}")
def replay(replay_id: str):
    return {
        "latest": query("SELECT * FROM latest_by_replay WHERE replay_id = %s", replay_id),
        "alerts": query("SELECT * FROM alerts WHERE replay_id = %s LIMIT 50", replay_id),
    }


@app.get("/api/replays/{replay_id}/drivers/{driver}")
def history(replay_id: str, driver: str):
    return query(
        f"SELECT * FROM recommendations WHERE replay_id = %s AND driver = %s LIMIT {HISTORY_ROWS}",
        replay_id, driver,
    )


@app.websocket("/ws/{replay_id}")
async def live(socket: WebSocket, replay_id: str):
    await socket.accept()
    hub.add(replay_id, socket)
    try:
        while True:
            await socket.receive_text()  # only to notice the client leaving
    except WebSocketDisconnect:
        pass
    finally:
        hub.remove(replay_id, socket)
