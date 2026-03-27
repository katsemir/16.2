from __future__ import annotations

import json
import math
import os
import threading
import time
import asyncio
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import jwt
import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Depends, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

APP_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = APP_DIR.parent
FRONTEND_DIR = PROJECT_ROOT / "frontend"
JWT_SECRET = os.getenv("JWT_SECRET", "change-this-secret-for-production")
JWT_ALGORITHM = "HS256"
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "smartcity/waste/+")
ANOMALY_JUMP_THRESHOLD = 28
RATE_LIMIT_WINDOW_SECONDS = 60
RATE_LIMIT_MAX_REQUESTS = 90
DRIVER_BASE = {"lat": 50.4501, "lng": 30.5234}

app = FastAPI(title="Smart Waste IoT", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class ContainerUpdate(BaseModel):
    fill_level: int = Field(ge=0, le=100)
    lat: float
    lng: float
    battery_level: int = Field(default=100, ge=0, le=100)
    temperature: float = 20.0
    status: str = "OK"
    timestamp: str | None = None


class ContainerRecord(ContainerUpdate):
    id: str
    predicted_24h: int = 0
    predicted_48h: int = 0
    predicted_week: int = 0
    anomaly: bool = False
    priority: str = "low"
    last_collection_at: str | None = None


class LoginRequest(BaseModel):
    username: str
    password: str


class ContainerPatch(BaseModel):
    lat: float | None = None
    lng: float | None = None
    status: str | None = None
    battery_level: int | None = Field(default=None, ge=0, le=100)
    fill_level: int | None = Field(default=None, ge=0, le=100)


USERS = {
    "admin": {"password": "admin123", "role": "admin"},
    "driver": {"password": "driver123", "role": "driver"},
    "citizen": {"password": "citizen123", "role": "citizen"},
}

CONTAINERS: dict[str, ContainerRecord] = {}
HISTORY: dict[str, deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=120))
CLIENTS: list[WebSocket] = []
RATE_LIMIT: dict[str, deque[float]] = defaultdict(deque)
LOCK = threading.Lock()
MAIN_LOOP = None


class ConnectionManager:
    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        CLIENTS.append(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        if websocket in CLIENTS:
            CLIENTS.remove(websocket)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        dead_clients: list[WebSocket] = []
        for client in CLIENTS:
            try:
                await client.send_json(payload)
            except Exception:
                dead_clients.append(client)
        for client in dead_clients:
            self.disconnect(client)


manager = ConnectionManager()


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def seed_containers() -> None:
    seed_points = [
        (50.4548, 30.5231), (50.4512, 30.5194), (50.4470, 30.5170), (50.4444, 30.5110),
        (50.4583, 30.5296), (50.4610, 30.5215), (50.4405, 30.5030), (50.4486, 30.5387),
        (50.4640, 30.5095), (50.4360, 30.5260),
    ]
    for index, (lat, lng) in enumerate(seed_points, start=1):
        container_id = f"bin_{index}"
        record = ContainerRecord(
            id=container_id,
            fill_level=(index * 9) % 100,
            lat=lat,
            lng=lng,
            battery_level=90 - index,
            temperature=18 + index / 3,
            status="OK",
            timestamp=utc_now().isoformat(),
            predicted_24h=min(100, ((index * 9) % 100) + 12),
            predicted_48h=min(100, ((index * 9) % 100) + 24),
            predicted_week=min(100, ((index * 9) % 100) + 50),
            anomaly=False,
            priority="high" if ((index * 9) % 100) > 70 else "medium" if ((index * 9) % 100) > 30 else "low",
        )
        CONTAINERS[container_id] = record
        HISTORY[container_id].append({
            "timestamp": record.timestamp,
            "fill_level": record.fill_level,
            "lat": record.lat,
            "lng": record.lng,
        })


def create_token(username: str, role: str) -> str:
    payload = {
        "sub": username,
        "role": role,
        "exp": utc_now() + timedelta(hours=12),
        "iat": utc_now(),
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def get_current_user(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    token = authorization.split(" ", 1)[1]
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except jwt.PyJWTError as exc:
        raise HTTPException(status_code=401, detail="Invalid token") from exc
    return {"username": payload["sub"], "role": payload["role"]}


def require_roles(*allowed_roles: str):
    def dependency(user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
        if user["role"] not in allowed_roles:
            raise HTTPException(status_code=403, detail="Insufficient permissions")
        return user
    return dependency


def trim_rate_limit(bucket: deque[float], now_ts: float) -> None:
    while bucket and now_ts - bucket[0] > RATE_LIMIT_WINDOW_SECONDS:
        bucket.popleft()


@app.middleware("http")
async def simple_rate_limit(request: Request, call_next):
    client_ip = request.client.host if request.client else "unknown"
    now_ts = time.time()
    bucket = RATE_LIMIT[client_ip]
    trim_rate_limit(bucket, now_ts)
    if len(bucket) >= RATE_LIMIT_MAX_REQUESTS:
        raise HTTPException(status_code=429, detail="Too many requests. Try again later.")
    bucket.append(now_ts)
    return await call_next(request)


def get_priority(fill_level: int) -> str:
    if fill_level > 70:
        return "high"
    if fill_level >= 30:
        return "medium"
    return "low"


def haversine_km(a_lat: float, a_lng: float, b_lat: float, b_lng: float) -> float:
    radius = 6371.0
    d_lat = math.radians(b_lat - a_lat)
    d_lng = math.radians(b_lng - a_lng)
    x = math.sin(d_lat / 2) ** 2 + math.cos(math.radians(a_lat)) * math.cos(math.radians(b_lat)) * math.sin(d_lng / 2) ** 2
    return 2 * radius * math.asin(math.sqrt(x))


def nearest_neighbor_route(stops: list[ContainerRecord]) -> dict[str, Any]:
    if not stops:
        return {"ordered_stops": [], "estimated_distance_km": 0.0}

    remaining = stops[:]
    current = DRIVER_BASE.copy()
    ordered: list[dict[str, Any]] = []
    total = 0.0

    while remaining:
        next_stop = min(
            remaining,
            key=lambda item: haversine_km(current["lat"], current["lng"], item.lat, item.lng),
        )
        leg = haversine_km(current["lat"], current["lng"], next_stop.lat, next_stop.lng)
        total += leg
        ordered.append({
            "id": next_stop.id,
            "lat": next_stop.lat,
            "lng": next_stop.lng,
            "fill_level": next_stop.fill_level,
            "leg_distance_km": round(leg, 2),
        })
        current = {"lat": next_stop.lat, "lng": next_stop.lng}
        remaining.remove(next_stop)

    total += haversine_km(current["lat"], current["lng"], DRIVER_BASE["lat"], DRIVER_BASE["lng"])
    traffic_multiplier = 1.12
    return {
        "ordered_stops": ordered,
        "estimated_distance_km": round(total * traffic_multiplier, 2),
        "start": DRIVER_BASE,
    }


def predict_fill_levels(container_id: str, current_fill: int) -> tuple[int, int, int]:
    history = list(HISTORY[container_id])
    if len(history) < 2:
        return min(100, current_fill + 10), min(100, current_fill + 20), min(100, current_fill + 45)

    deltas = []
    for prev, cur in zip(history, history[1:]):
        deltas.append(cur["fill_level"] - prev["fill_level"])
    avg_step = sum(deltas) / max(1, len(deltas))
    growth = max(0.0, avg_step)

    p24 = min(100, round(current_fill + growth * 6))
    p48 = min(100, round(current_fill + growth * 12))
    pweek = min(100, round(current_fill + growth * 42))
    return p24, p48, pweek


def is_anomaly(container_id: str, new_fill: int) -> bool:
    history = list(HISTORY[container_id])
    if not history:
        return False
    last_fill = history[-1]["fill_level"]
    if abs(new_fill - last_fill) >= ANOMALY_JUMP_THRESHOLD:
        return True
    return new_fill > 95 and len(history) >= 2 and history[-1]["fill_level"] < 70


async def publish_dashboard_state(container: ContainerRecord) -> None:
    summary = analytics_summary()
    route = route_plan(70)
    await manager.broadcast({
        "type": "container_update",
        "container": container.model_dump(),
        "summary": summary,
        "route": route,
    })


def upsert_container_from_sensor(container_id: str, payload: dict[str, Any]) -> ContainerRecord:
    with LOCK:
        p24, p48, pweek = predict_fill_levels(container_id, int(payload["fill_level"]))
        anomaly_flag = is_anomaly(container_id, int(payload["fill_level"]))
        previous = CONTAINERS.get(container_id)
        record = ContainerRecord(
            id=container_id,
            fill_level=int(payload["fill_level"]),
            lat=float(payload["lat"]),
            lng=float(payload["lng"]),
            battery_level=int(payload.get("battery_level", previous.battery_level if previous else 100)),
            temperature=float(payload.get("temperature", previous.temperature if previous else 20.0)),
            status=payload.get("status", "ANOMALY" if anomaly_flag else "OK"),
            timestamp=payload.get("timestamp") or utc_now().isoformat(),
            predicted_24h=p24,
            predicted_48h=p48,
            predicted_week=pweek,
            anomaly=anomaly_flag,
            priority=get_priority(int(payload["fill_level"])),
            last_collection_at=previous.last_collection_at if previous else None,
        )
        CONTAINERS[container_id] = record
        HISTORY[container_id].append({
            "timestamp": record.timestamp,
            "fill_level": record.fill_level,
            "lat": record.lat,
            "lng": record.lng,
        })
        return record


def analytics_summary() -> dict[str, Any]:
    items = list(CONTAINERS.values())
    total = len(items)
    critical = [item for item in items if item.fill_level > 70]
    anomalies = [item for item in items if item.anomaly]
    avg_fill = round(sum(item.fill_level for item in items) / total, 2) if items else 0
    return {
        "total_containers": total,
        "average_fill_level": avg_fill,
        "critical_containers": len(critical),
        "anomaly_count": len(anomalies),
        "collection_frequency_estimate_per_day": max(1, math.ceil(len(critical) / 3)) if total else 0,
    }


def route_plan(threshold: int = 70) -> dict[str, Any]:
    eligible = [container for container in CONTAINERS.values() if container.fill_level >= threshold]
    return nearest_neighbor_route(eligible)


def mqtt_on_connect(client, userdata, flags, rc):
    print(f"MQTT connected with rc={rc}")
    client.subscribe(MQTT_TOPIC)


def mqtt_on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        container_id = payload["id"]
        record = upsert_container_from_sensor(container_id, payload)
        if MAIN_LOOP is not None:
            asyncio.run_coroutine_threadsafe(publish_dashboard_state(record), MAIN_LOOP)
    except Exception as exc:
        print(f"MQTT processing error: {exc}")


def start_mqtt_listener() -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
    client.on_connect = mqtt_on_connect
    client.on_message = mqtt_on_message
    try:
        client.connect(MQTT_BROKER, MQTT_PORT, 60)
        client.loop_start()
    except Exception as exc:
        print(f"MQTT unavailable: {exc}")


@app.on_event("startup")
def on_startup() -> None:
    global MAIN_LOOP
    MAIN_LOOP = asyncio.get_event_loop()
    if not CONTAINERS:
        seed_containers()
    start_mqtt_listener()


@app.post("/api/auth/login")
def login(payload: LoginRequest):
    user = USERS.get(payload.username)
    if not user or user["password"] != payload.password:
        raise HTTPException(status_code=401, detail="Wrong username or password")
    return {
        "access_token": create_token(payload.username, user["role"]),
        "role": user["role"],
        "username": payload.username,
    }


@app.get("/api/me")
def me(user: dict[str, Any] = Depends(get_current_user)):
    return user


@app.get("/api/containers")
def get_containers(user: dict[str, Any] = Depends(require_roles("admin", "driver", "citizen"))):
    return [container.model_dump() for container in CONTAINERS.values()]


@app.get("/api/containers/{container_id}")
def get_container(container_id: str, user: dict[str, Any] = Depends(require_roles("admin", "driver", "citizen"))):
    container = CONTAINERS.get(container_id)
    if not container:
        raise HTTPException(status_code=404, detail="Container not found")
    return container.model_dump()


@app.post("/api/containers")
def create_container(container: ContainerRecord, user: dict[str, Any] = Depends(require_roles("admin"))):
    if container.id in CONTAINERS:
        raise HTTPException(status_code=409, detail="Container already exists")
    CONTAINERS[container.id] = container
    return container.model_dump()


@app.patch("/api/containers/{container_id}")
def patch_container(container_id: str, patch: ContainerPatch, user: dict[str, Any] = Depends(require_roles("admin", "driver"))):
    current = CONTAINERS.get(container_id)
    if not current:
        raise HTTPException(status_code=404, detail="Container not found")
    updated_data = current.model_dump()
    for key, value in patch.model_dump(exclude_none=True).items():
        updated_data[key] = value
    updated_data["predicted_24h"], updated_data["predicted_48h"], updated_data["predicted_week"] = predict_fill_levels(container_id, updated_data["fill_level"])
    updated_data["priority"] = get_priority(updated_data["fill_level"])
    updated_data["timestamp"] = utc_now().isoformat()
    updated = ContainerRecord(**updated_data)
    CONTAINERS[container_id] = updated
    return updated.model_dump()


@app.delete("/api/containers/{container_id}")
def delete_container(container_id: str, user: dict[str, Any] = Depends(require_roles("admin"))):
    if container_id not in CONTAINERS:
        raise HTTPException(status_code=404, detail="Container not found")
    del CONTAINERS[container_id]
    return {"deleted": True}


@app.post("/api/sensor-ingest")
def ingest_sensor_data(payload: dict[str, Any]):
    required = {"id", "fill_level", "lat", "lng"}
    if not required.issubset(payload.keys()):
        raise HTTPException(status_code=400, detail="Missing required sensor fields")
    record = upsert_container_from_sensor(payload["id"], payload)
    return {"saved": True, "container": record.model_dump()}


@app.get("/api/analytics/summary")
def get_summary(user: dict[str, Any] = Depends(require_roles("admin", "driver", "citizen"))):
    return analytics_summary()


@app.get("/api/analytics/predictions/{container_id}")
def get_predictions(container_id: str, user: dict[str, Any] = Depends(require_roles("admin", "driver", "citizen"))):
    container = CONTAINERS.get(container_id)
    if not container:
        raise HTTPException(status_code=404, detail="Container not found")
    return {
        "id": container_id,
        "next_24h": container.predicted_24h,
        "next_48h": container.predicted_48h,
        "next_week": container.predicted_week,
        "anomaly": container.anomaly,
    }


@app.get("/api/routes/optimized")
def get_route(threshold: int = 70, user: dict[str, Any] = Depends(require_roles("admin", "driver"))):
    return route_plan(threshold)


@app.websocket("/ws/dashboard")
async def dashboard_ws(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        await websocket.send_json({
            "type": "initial_state",
            "containers": [container.model_dump() for container in CONTAINERS.values()],
            "summary": analytics_summary(),
            "route": route_plan(70),
        })
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)


@app.get("/")
def serve_index():
    return FileResponse(FRONTEND_DIR / "index.html")


app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")
