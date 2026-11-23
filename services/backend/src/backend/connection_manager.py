import json
from typing import Any

from fastapi import WebSocket


class ConnectionManager:
    def __init__(self):
        self.connections: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.connections.add(websocket)

    def disconnect(self, websocket: WebSocket):
        self.connections.discard(websocket)

    async def broadcast(self, message: Any):
        data = json.dumps(message)

        for connection in list(self.connections):
            try:
                await connection.send_text(data)
            except Exception:
                self.disconnect(connection)
