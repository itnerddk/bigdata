import asyncio
import random
import time

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from backend.connection_manager import ConnectionManager

app = FastAPI()
manager = ConnectionManager()

YEARS = {"2021", "2022", "2023", "2024", "2025"}
PRIXES = [
        "abu_dhabi_grand_prix",
        "austrian_grand_prix",
        "azerbaijan_grand_prix",
        "bahrain_grand_prix",
        "belgian_grand_prix",
        "british_grand_prix",
        "dutch_grand_prix",
        "emilia_romagna_grand_prix",
        "french_grand_prix",
        "hungarian_grand_prix",
        "italian_grand_prix",
        "mexico_city_grand_prix",
        "monaco_grand_prix",
        "portuguese_grand_prix",
        "qatar_grand_prix",
        "russian_grand_prix",
        "saudi_arabian_grand_prix",
        "spanish_grand_prix",
        "styrian_grand_prix",
        "sÃ£o_paulo_grand_prix",
        "turkish_grand_prix",
        "united_states_grand_prix",
]


@app.get("/prixes")
async def get_prixes():
    return {year: PRIXES for year in YEARS}


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)

    try:
        while True:
            message = await websocket.receive_json()

            if message.get("type") == "subscribe":
                prix = message.get("prix")
                manager.subscribe(websocket, prix)
                print(f"websocket {websocket} subscribes to {prix}")

    except WebSocketDisconnect:
        pass
    except ValueError:
        await websocket.close(code=1003, reason="Subscription must be valid JSON")
    finally:
        manager.disconnect(websocket)


@app.on_event("startup")
async def start_sensor_simulator():
    asyncio.create_task(sensor_simulator())


async def sensor_simulator():
    while True:
        year = random.choice(sorted(YEARS))
        prix = random.choice(PRIXES)

        reading = {
            "sensorId": random.choice(
                [
                    "driver-01",
                    "temperature-02",
                    "humidity-01",
                ]
            ),
            "timestamp": int(time.time() * 1000),
            "value": round(random.uniform(18.0, 30.0), 2),
        }

        await manager.broadcast(reading, f"{year}/{prix}")
        await asyncio.sleep(1 / 1000)
