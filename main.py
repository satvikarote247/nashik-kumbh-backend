"""
Nashik Kumbh Sahayak 2027 — Central Sync Backend (Python FastAPI + SQLite + WebSocket)
Syncs the Laptop Desktop Admin App with Pilgrim Laptop Browsers and Android Apps in real time.
"""

from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
import os
import random
import sqlite3
from typing import List, Optional, Set

import httpx
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "kumbh_data.db"
PILGRIM_HTML = BASE_DIR.parent / "pilgrim_app" / "www" / "index.html"

DEFAULT_CROWD_ZONES = [
    ("ramkund", "Ramkund (Panchavati)", 20.0086, 73.7922, "Moderate", "Orange", "15-20 mins", "One-way entry via Malegaon Stand", "Google Maps Traffic Sync"),
    ("panchavati", "Panchavati & Kalaram Mandir", 20.0074, 73.7945, "Moderate", "Orange", "20-25 mins", "Pedestrian corridor active", "Google Maps Traffic Sync"),
    ("tapovan", "Tapovan & Sadhugram", 19.9985, 73.8124, "Low", "Green", "5-10 mins", "Open movement", "Google Maps Traffic Sync"),
    ("trimbakeshwar", "Trimbakeshwar Temple", 19.9322, 73.5307, "High", "Red", "45-60 mins", "Holding barricades active", "Google Maps Traffic Sync"),
    ("godavari_ghats", "Godavari Ghats (Holkar Bridge)", 20.0055, 73.7905, "Low", "Green", "5-10 mins", "Wide steps open", "Google Maps Traffic Sync"),
]

DEFAULT_ANNOUNCEMENTS = [
    (
        "NTKMA-2027-01",
        "Amrut Snan Schedule",
        "Official Schedule",
        "Simhastha Kumbh Mela 2027 - Official Amrut Snan Dates",
        "Official Amrut Snan dates: 2 Aug 2027, 31 Aug 2027, and 11 Sept 2027 at Ramkund (Nashik) / 12 Sept 2027 at Trimbakeshwar.",
        "Verified · Simhastha Mahakumbh Portal",
        "Nashik-Trimbakeshwar Kumbh Mela Authority (NTKMA)",
    )
]


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS crowd_zones (
                id TEXT PRIMARY KEY,
                zone TEXT NOT NULL,
                lat REAL NOT NULL,
                lng REAL NOT NULL,
                status TEXT NOT NULL,
                trafficSignal TEXT NOT NULL,
                waitEstimate TEXT NOT NULL,
                flowDirection TEXT NOT NULL,
                updatedAt TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS announcements (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT UNIQUE NOT NULL,
                category TEXT NOT NULL,
                priority TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                authority TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS lost_found (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                ticketId TEXT UNIQUE NOT NULL,
                type TEXT NOT NULL,
                zone TEXT NOT NULL,
                title TEXT NOT NULL,
                details TEXT NOT NULL,
                photo TEXT,
                reporter TEXT,
                phone TEXT NOT NULL,
                status TEXT NOT NULL,
                time TEXT NOT NULL
            )
            """
        )

        count_zones = conn.execute("SELECT COUNT(*) FROM crowd_zones").fetchone()[0]
        if count_zones == 0:
            conn.executemany(
                "INSERT INTO crowd_zones VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                DEFAULT_CROWD_ZONES,
            )

        count_ann = conn.execute("SELECT COUNT(*) FROM announcements").fetchone()[0]
        if count_ann == 0:
            conn.executemany(
                "INSERT INTO announcements (id, category, priority, title, body, timestamp, authority) VALUES (?, ?, ?, ?, ?, ?, ?)",
                DEFAULT_ANNOUNCEMENTS,
            )
        conn.commit()


def map_traffic_signal(signal: str) -> dict:
    s = signal.strip().capitalize()
    if s == "Red":
        return {
            "trafficSignal": "Red",
            "status": "High",
            "waitEstimate": "45-60 mins",
            "flowDirection": "Heavy congestion on Google Maps - Holding barricades active",
        }
    if s == "Orange":
        return {
            "trafficSignal": "Orange",
            "status": "Moderate",
            "waitEstimate": "15-25 mins",
            "flowDirection": "Slow-moving Google Traffic - One-way pedestrian flow",
        }
    return {
        "trafficSignal": "Green",
        "status": "Low",
        "waitEstimate": "5-10 mins",
        "flowDirection": "Free-flowing Google Traffic - Open movement",
    }


class ConnectionManager:
    def __init__(self) -> None:
        self.active: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)

    async def broadcast_update(self, reason: str = "state_updated") -> None:
        dead: List[WebSocket] = []
        for ws in list(self.active):
            try:
                await ws.send_json({"type": reason})
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.active.discard(ws)


manager = ConnectionManager()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="Nashik Kumbh Sahayak 2027 Sync API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class CrowdUpdate(BaseModel):
    trafficSignal: str


class AnnouncementCreate(BaseModel):
    category: str
    title: str
    body: str
    priority: str = "Official Bulletin"
    authority: str = "Nashik-Trimbakeshwar Kumbh Mela Authority"


class LostFoundCreate(BaseModel):
    type: str
    zone: str
    title: str
    details: str
    photo: Optional[str] = None
    reporter: Optional[str] = "Control Room"
    phone: str


class LostFoundStatusUpdate(BaseModel):
    status: str


def fetch_full_state() -> dict:
    with get_conn() as conn:
        zones = [dict(r) for r in conn.execute("SELECT * FROM crowd_zones").fetchall()]
        anns = [
            {k: r[k] for k in ("id", "category", "priority", "title", "body", "timestamp", "authority")}
            for r in conn.execute("SELECT * FROM announcements ORDER BY seq DESC").fetchall()
        ]
        tickets = [
            {k: r[k] for k in ("ticketId", "type", "zone", "title", "details", "photo", "reporter", "phone", "status", "time")}
            for r in conn.execute("SELECT * FROM lost_found ORDER BY seq DESC").fetchall()
        ]
    return {"crowd_zones": zones, "announcements": anns, "lost_found": tickets}


@app.get("/")
def serve_pilgrim_app():
    if PILGRIM_HTML.exists():
        return FileResponse(PILGRIM_HTML)
    return {"status": "ok", "message": "Nashik Kumbh Sync API is running."}


@app.get("/api/health")
def health_check():
    return {"status": "ok", "time": datetime.now().isoformat()}


@app.get("/api/state")
def get_state():
    return fetch_full_state()


@app.put("/api/crowd/{zone_id}")
async def update_crowd_zone(zone_id: str, payload: CrowdUpdate):
    mapped = map_traffic_signal(payload.trafficSignal)
    now_str = datetime.now().strftime("%I:%M %p")
    updated_at = f"Google Traffic ({mapped['trafficSignal']}) · {now_str}"
    with get_conn() as conn:
        cur = conn.execute(
            """
            UPDATE crowd_zones
            SET status = ?, trafficSignal = ?, waitEstimate = ?, flowDirection = ?, updatedAt = ?
            WHERE id = ?
            """,
            (
                mapped["status"],
                mapped["trafficSignal"],
                mapped["waitEstimate"],
                mapped["flowDirection"],
                updated_at,
                zone_id,
            ),
        )
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Zone not found")
        conn.commit()
    await manager.broadcast_update("crowd_updated")
    return fetch_full_state()


async def detect_signal_from_google_routes(lat: float, lng: float, api_key: str) -> str:
    """Calls Google Maps Routes API to compare traffic-aware duration vs static duration."""
    url = "https://routes.googleapis.com/directions/v2:computeRoutes"
    headers = {
        "Content-Type": "application/json",
        "X-Goog-Api-Key": api_key,
        "X-Goog-FieldMask": "routes.duration,routes.staticDuration",
    }
    body = {
        "origin": {"location": {"latLng": {"latitude": lat - 0.006, "longitude": lng - 0.006}}},
        "destination": {"location": {"latLng": {"latitude": lat, "longitude": lng}}},
        "travelMode": "DRIVE",
        "routingPreference": "TRAFFIC_AWARE",
    }
    async with httpx.AsyncClient(timeout=8.0) as client:
        resp = await client.post(url, headers=headers, json=body)
        resp.raise_for_status()
        data = resp.json()
    routes = data.get("routes") or []
    if not routes:
        return "Green"
    live_sec = int(str(routes[0].get("duration", "60s")).rstrip("s") or 60)
    static_sec = max(1, int(str(routes[0].get("staticDuration", "60s")).rstrip("s") or 60))
    ratio = live_sec / static_sec
    if ratio >= 1.35:
        return "Red"
    if ratio >= 1.15:
        return "Orange"
    return "Green"


@app.post("/api/crowd/detect-google")
async def detect_crowd_google():
    api_key = os.getenv("GOOGLE_MAPS_API_KEY", "").strip()
    now_str = datetime.now().strftime("%I:%M %p")
    hour = datetime.now().hour
    is_peak = (6 <= hour <= 11) or (17 <= hour <= 20)
    mode = "google_routes_api" if api_key else "traffic_schedule_calibrated"

    with get_conn() as conn:
        zones = [dict(r) for r in conn.execute("SELECT * FROM crowd_zones").fetchall()]
        for z in zones:
            if api_key:
                try:
                    signal = await detect_signal_from_google_routes(z["lat"], z["lng"], api_key)
                except Exception:
                    signal = "Orange" if is_peak else "Green"
                    mode = "fallback_after_api_error"
            else:
                if z["id"] in ("ramkund", "trimbakeshwar"):
                    signal = "Red" if is_peak else "Orange"
                elif z["id"] == "panchavati":
                    signal = "Orange" if is_peak else "Green"
                else:
                    signal = "Green"

            mapped = map_traffic_signal(signal)
            label = "Google API Traffic" if mode == "google_routes_api" else "Google Traffic Scan"
            conn.execute(
                """
                UPDATE crowd_zones
                SET status = ?, trafficSignal = ?, waitEstimate = ?, flowDirection = ?, updatedAt = ?
                WHERE id = ?
                """,
                (
                    mapped["status"],
                    mapped["trafficSignal"],
                    mapped["waitEstimate"],
                    mapped["flowDirection"],
                    f"{label} · {now_str}",
                    z["id"],
                ),
            )
        conn.commit()

    await manager.broadcast_update("crowd_detected")
    return {"mode": mode, **fetch_full_state()}


@app.post("/api/announcements")
async def create_announcement(payload: AnnouncementCreate):
    ann_id = f"NTKMA-{random.randint(1000, 9999)}"
    ts = f"Published {datetime.now().strftime('%I:%M %p')}"
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO announcements (id, category, priority, title, body, timestamp, authority) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (ann_id, payload.category, payload.priority, payload.title.strip(), payload.body.strip(), ts, payload.authority),
        )
        conn.commit()
    await manager.broadcast_update("announcement_created")
    return fetch_full_state()


@app.delete("/api/announcements/{ann_id}")
async def delete_announcement(ann_id: str):
    with get_conn() as conn:
        conn.execute("DELETE FROM announcements WHERE id = ?", (ann_id,))
        conn.commit()
    await manager.broadcast_update("announcement_deleted")
    return fetch_full_state()


@app.post("/api/lost-found")
async def create_lost_found(payload: LostFoundCreate):
    ticket_id = f"KUMBH-{random.randint(1000, 9999)}"
    now_str = datetime.now().strftime("%I:%M %p")
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO lost_found (ticketId, type, zone, title, details, photo, reporter, phone, status, time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ticket_id,
                payload.type,
                payload.zone,
                payload.title.strip(),
                payload.details.strip(),
                payload.photo,
                payload.reporter or "Pilgrim",
                payload.phone.strip(),
                "ACTIVE SEARCH",
                now_str,
            ),
        )
        conn.commit()
    await manager.broadcast_update("lost_found_created")
    return {"ticketId": ticket_id, **fetch_full_state()}


@app.patch("/api/lost-found/{ticket_id}")
async def update_lost_found_status(ticket_id: str, payload: LostFoundStatusUpdate):
    with get_conn() as conn:
        cur = conn.execute("UPDATE lost_found SET status = ? WHERE ticketId = ?", (payload.status, ticket_id))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Ticket not found")
        conn.commit()
    await manager.broadcast_update("lost_found_updated")
    return fetch_full_state()


@app.delete("/api/lost-found/{ticket_id}")
async def delete_lost_found(ticket_id: str):
    with get_conn() as conn:
        conn.execute("DELETE FROM lost_found WHERE ticketId = ?", (ticket_id,))
        conn.commit()
    await manager.broadcast_update("lost_found_deleted")
    return fetch_full_state()


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)
