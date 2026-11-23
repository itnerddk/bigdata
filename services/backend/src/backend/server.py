import asyncio
import random
import time

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from backend.connection_manager import ConnectionManager

app = FastAPI()
manager = ConnectionManager()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)

    try:
        while True: # keep alive
            await websocket.receive_text()

    except WebSocketDisconnect:
        manager.disconnect(websocket)


@app.on_event("startup")
async def start_sensor_simulator():
    asyncio.create_task(sensor_simulator())


async def sensor_simulator():
    while True:
        reading = {
            "sensorId": random.choice(
                [
                    "temperature-01",
                    "temperature-02",
                    "humidity-01",
                ]
            ),
            "timestamp": int(time.time() * 1000),
            "value": round(random.uniform(18.0, 30.0), 2),
        }

        await manager.broadcast(reading)
        await asyncio.sleep(1/80)
