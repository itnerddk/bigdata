import json
from typing import Any

from fastapi import WebSocket


class ConnectionManager:
    def __init__(self):
        self.connections: set[WebSocket] = set()
        self.subscriptions: dict[WebSocket, str] = {}

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.connections.add(websocket)

    def subscribe(self, websocket: WebSocket, topic: str):
        self.subscriptions[websocket] = topic

    def disconnect(self, websocket: WebSocket):
        self.connections.discard(websocket)
        self.subscriptions.pop(websocket, None)

    async def broadcast(self, topic: str, message: Any):
        data = json.dumps(message)

        for connection in list(self.connections):
            if self.subscriptions.get(connection) != topic:
                continue

            try:
                await connection.send_text(data)
            except Exception:
                self.disconnect(connection)
