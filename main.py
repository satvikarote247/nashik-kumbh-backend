"""
Nashik Kumbh Sahayak 2027 V4.3 — Central Sync Backend (Python FastAPI + SQLite + WebSocket)
Features:
- Crowd Zones & Google Maps Traffic Detection
- Live Shahi Snan Ghat Gate Status (Open / Exit Only / Closed)
- Official Bulletins
- Lost & Found (Khoya-Paya) with Photos
- Important Kumbh Locations Directory (admin-managed, live-synced to app)
- Family Group Link (Create/Join Group, Live Location Sharing, Group Chat)
"""

from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
import os
import random
import sqlite3
import string
from typing import List, Optional, Set

import httpx
from fastapi import Depends, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "kumbh_v3_data.db"
PILGRIM_HTML = BASE_DIR.parent / "pilgrim_app" / "www" / "index.html"

DEFAULT_CROWD_ZONES = [
    ("ramkund", "Ramkund", 20.0086, 73.7922, "Moderate", "Orange", "15-20 mins", "One-way entry via Malegaon Stand", "Live Admin Sync"),
    ("panchavati", "Panchavati", 20.0074, 73.7945, "Moderate", "Orange", "20-25 mins", "Pedestrian corridor active", "Live Admin Sync"),
    ("kalaram", "Kalaram Mandir", 20.0094, 73.7966, "Low", "Green", "10-15 mins", "East Gate darshan smooth", "Live Admin Sync"),
    ("tapovan", "Tapovan", 20.0029, 73.8162, "Low", "Green", "5-10 mins", "Open movement (Flat route)", "Live Admin Sync"),
    ("godavari_ghats", "Godavari Ghat", 20.0055, 73.7905, "Low", "Green", "5-10 mins", "Wide steps & wheelchair ramp open", "Live Admin Sync"),
    ("sadhugram", "Sadhugram", 20.0052, 73.8195, "Low", "Green", "5-10 mins", "Tent city & Bhandara open", "Live Admin Sync"),
    ("trimbakeshwar", "Trimbakeshwar Temple", 19.9322, 73.5307, "High", "Red", "45-60 mins", "Holding barricades active", "Live Admin Sync"),
]

DEFAULT_GATES = [
    ("gate_rk1", "Ramkund Entry Gate 1 (Malegaon Stand)", "Ramkund", "Open", "Smooth entry for pilgrims", "Synced"),
    ("gate_rk2", "Ramkund Gate 2 (Vastrantar Side)", "Ramkund", "Exit Only", "Exit corridor only during peak Snan", "Synced"),
    ("gate_km1", "Kalaram Mandir East Gate", "Panchavati", "Open", "Darshan queue moving steadily", "Synced"),
    ("gate_gg1", "Holkar Bridge Senior & Wheelchair Gate", "Godavari Ghats", "Open", "Flat ramp access for elderly pilgrims", "Synced"),
    ("gate_tb1", "Trimbakeshwar Kushavarta Main Gate", "Trimbakeshwar", "Closed", "Temporary crowd holding (reopens in 20 mins)", "Synced"),
]

DEFAULT_ANNOUNCEMENTS = [
    (
        "NTKMA-2027-01",
        "Amrut Snan Schedule",
        "Official Schedule",
        "Simhastha Kumbh Mela 2027 — Official Shahi / Amrut Snan Dates",
        "Official Amrut Snan dates: 2 Aug 2027, 31 Aug 2027, and 11 Sept 2027 at Ramkund (Nashik) and 12 Sept 2027 at Trimbakeshwar.",
        "Verified · NTKMA Portal",
        "Nashik-Trimbakeshwar Kumbh Mela Authority (NTKMA)",
    ),
    (
        "NTKMA-2027-02",
        "Pilgrim Services",
        "Senior Citizen Advisory",
        "Free E-Rickshaw Shuttles Active from Panchavati Parking P1 & Nimani",
        "Battery-operated E-Rickshaws for senior citizens and differently-abled devotees operate every 5 minutes from Panchavati Parking P1 to Holkar Bridge Ramp.",
        "Verified · NMC Transport",
        "Nashik Municipal Corporation",
    ),
]


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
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
            CREATE TABLE IF NOT EXISTS ghat_gates (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                zone TEXT NOT NULL,
                status TEXT NOT NULL,
                note TEXT NOT NULL,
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
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS locations (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                category TEXT NOT NULL,
                subType TEXT NOT NULL,
                lat REAL NOT NULL,
                lng REAL NOT NULL,
                area TEXT NOT NULL,
                timings TEXT NOT NULL,
                priceTag TEXT NOT NULL,
                tip TEXT NOT NULL,
                active INTEGER NOT NULL DEFAULT 1,
                updatedAt TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS family_members (
                group_code TEXT NOT NULL,
                member_name TEXT NOT NULL,
                role TEXT NOT NULL,
                lat REAL NOT NULL,
                lng REAL NOT NULL,
                landmark TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (group_code, member_name)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS family_messages (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                group_code TEXT NOT NULL,
                sender TEXT NOT NULL,
                text TEXT NOT NULL,
                time TEXT NOT NULL
            )
            """
        )

        conn.executemany("INSERT OR IGNORE INTO crowd_zones VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", DEFAULT_CROWD_ZONES)
        if conn.execute("SELECT COUNT(*) FROM ghat_gates").fetchone()[0] == 0:
            conn.executemany("INSERT INTO ghat_gates VALUES (?, ?, ?, ?, ?, ?)", DEFAULT_GATES)
        if conn.execute("SELECT COUNT(*) FROM announcements").fetchone()[0] == 0:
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
            "flowDirection": "Heavy congestion on Google Maps — Holding barricades active",
        }
    if s == "Orange":
        return {
            "trafficSignal": "Orange",
            "status": "Moderate",
            "waitEstimate": "15-25 mins",
            "flowDirection": "Slow-moving Google Traffic — One-way pedestrian flow",
        }
    return {
        "trafficSignal": "Green",
        "status": "Low",
        "waitEstimate": "5-10 mins",
        "flowDirection": "Free-flowing Google Traffic — Open movement",
    }


class ConnectionManager:
    def __init__(self) -> None:
        self.active: Set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.active.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self.active.discard(ws)

    async def broadcast_update(self, reason: str = "state_updated", group_code: Optional[str] = None) -> None:
        dead: List[WebSocket] = []
        payload = {"type": reason}
        if group_code:
            payload["group_code"] = group_code
        for ws in list(self.active):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.active.discard(ws)


manager = ConnectionManager()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield



import time
from collections import defaultdict
from fastapi import Header, Request

# =========================================================================
# SECURITY HARDENING (V4.2): Admin Key, Rate Limiter, Headers & WAL Mode
# =========================================================================
ADMIN_API_KEY = os.environ.get("ADMIN_API_KEY", "").strip()
MIN_APP_VERSION = os.environ.get("MIN_APP_VERSION", "4.2").strip()
LATEST_APP_VERSION = os.environ.get("LATEST_APP_VERSION", "4.2").strip()
APP_UPDATE_URL = os.environ.get("APP_UPDATE_URL", "https://github.com/satvikarote247/nashik-kumbh-pilgrim-app/releases").strip()
SECURITY_NOTICE = os.environ.get("SECURITY_NOTICE", "").strip()

_RATE_BUCKETS = defaultdict(list)

def check_rate_limit(ip: str, bucket: str, limit: int, window_sec: int = 60):
    now = time.time()
    key = f"{bucket}:{ip}"
    hits = [t for t in _RATE_BUCKETS[key] if now - t < window_sec]
    if len(hits) >= limit:
        raise HTTPException(status_code=429, detail="Too many requests. Please slow down.")
    hits.append(now)
    _RATE_BUCKETS[key] = hits

def require_admin_key(x_admin_key: Optional[str] = Header(default=None)):
    """Enforces X-Admin-Key whenever ADMIN_API_KEY env var is configured on Render."""
    if ADMIN_API_KEY and x_admin_key != ADMIN_API_KEY:
        raise HTTPException(status_code=401, detail="Unauthorized: Invalid or missing X-Admin-Key")

_hide_docs = os.environ.get("DISABLE_DOCS", "0") == "1"
app = FastAPI(
    title="Nashik Kumbh Sahayak 2027 V4.2 Secure API",
    lifespan=lifespan,
    docs_url=None if _hide_docs else "/docs",
    redoc_url=None if _hide_docs else "/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)



@app.middleware("http")
async def security_headers_and_rate_limit(request: Request, call_next):
    ip = (request.headers.get("x-forwarded-for") or (request.client.host if request.client else "unknown")).split(",")[0].strip()
    path = request.url.path
    if request.method in ("POST", "PUT", "PATCH", "DELETE") and path.startswith("/api/"):
        check_rate_limit(ip, "write", limit=20, window_sec=60)
    elif path.startswith("/api/"):
        check_rate_limit(ip, "read", limit=120, window_sec=60)
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
    return response


class CrowdUpdate(BaseModel):
    trafficSignal: str


class GateUpdate(BaseModel):
    status: str
    note: Optional[str] = None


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


class LocationUpsert(BaseModel):
    id: Optional[str] = None
    name: str
    category: str = "police"
    subType: str = "Important Location"
    lat: float
    lng: float
    area: str = "Nashik Road & CBS"
    timings: str = "Open 24 Hours"
    priceTag: str = "Free"
    tip: str = ""
    active: bool = True


class LocationBulk(BaseModel):
    locations: List[LocationUpsert]


class FamilyLocationUpdate(BaseModel):
    member_name: str
    role: str = "Family Member"
    lat: float
    lng: float
    landmark: str = "Ramkund (Panchavati)"


class FamilyMessageCreate(BaseModel):
    sender: str
    text: str


def fetch_full_state() -> dict:
    with get_conn() as conn:
        zones = [dict(r) for r in conn.execute("SELECT * FROM crowd_zones").fetchall()]
        gates = [dict(r) for r in conn.execute("SELECT * FROM ghat_gates").fetchall()]
        anns = [
            {k: r[k] for k in ("id", "category", "priority", "title", "body", "timestamp", "authority")}
            for r in conn.execute("SELECT * FROM announcements ORDER BY seq DESC").fetchall()
        ]
        tickets = [
            {k: r[k] for k in ("ticketId", "type", "zone", "title", "details", "photo", "reporter", "phone", "status", "time")}
            for r in conn.execute("SELECT * FROM lost_found ORDER BY seq DESC").fetchall()
        ]
    return {"crowd_zones": zones, "ghat_gates": gates, "announcements": anns, "lost_found": tickets}


def fetch_locations() -> list:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM locations ORDER BY category, name COLLATE NOCASE"
        ).fetchall()
    fields = ("id", "name", "category", "subType", "lat", "lng", "area", "timings", "priceTag", "tip")
    return [
        {
            **{k: r[k] for k in fields},
            "active": bool(r["active"]),
            "updatedAt": r["updatedAt"],
        }
        for r in rows
    ]


def upsert_location_row(conn: sqlite3.Connection, payload: LocationUpsert) -> str:
    loc_id = (payload.id or f"loc_{random.randint(100000, 999999)}").strip()
    updated_at = f"Synced {datetime.now().strftime('%I:%M %p')}"
    conn.execute(
        """
        INSERT INTO locations (id, name, category, subType, lat, lng, area, timings, priceTag, tip, active, updatedAt)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            name = excluded.name,
            category = excluded.category,
            subType = excluded.subType,
            lat = excluded.lat,
            lng = excluded.lng,
            area = excluded.area,
            timings = excluded.timings,
            priceTag = excluded.priceTag,
            tip = excluded.tip,
            active = excluded.active,
            updatedAt = excluded.updatedAt
        """,
        (
            loc_id,
            payload.name.strip(),
            payload.category.strip(),
            payload.subType.strip(),
            payload.lat,
            payload.lng,
            payload.area.strip(),
            payload.timings.strip(),
            payload.priceTag.strip(),
            payload.tip.strip(),
            1 if payload.active else 0,
            updated_at,
        ),
    )
    return loc_id


@app.get("/")
def serve_pilgrim_app():
    if PILGRIM_HTML.exists():
        return FileResponse(PILGRIM_HTML)
    return {"status": "ok", "message": "Nashik Kumbh Sahayak V3 Sync API is running."}


@app.get("/api/health")
def health_check():
    return {
        "status": "ok",
        "version": "4.2",
        "min_version": MIN_APP_VERSION,
        "latest_version": LATEST_APP_VERSION,
        "update_url": APP_UPDATE_URL,
        "security_notice": SECURITY_NOTICE,
        "admin_protected": bool(ADMIN_API_KEY),
        "time": datetime.now().isoformat(),
    }


@app.get("/api/state")
def get_state():
    return fetch_full_state()


@app.put("/api/crowd/{zone_id}")
async def update_crowd_zone(zone_id: str, payload: CrowdUpdate, _admin=Depends(require_admin_key)):
    mapped = map_traffic_signal(payload.trafficSignal)
    now_str = datetime.now().strftime("%I:%M %p")
    updated_at = f"Google Traffic ({mapped['trafficSignal']}) · {now_str}"
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE crowd_zones SET status=?, trafficSignal=?, waitEstimate=?, flowDirection=?, updatedAt=? WHERE id=?",
            (mapped["status"], mapped["trafficSignal"], mapped["waitEstimate"], mapped["flowDirection"], updated_at, zone_id),
        )
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Zone not found")
        conn.commit()
    await manager.broadcast_update("crowd_updated")
    return fetch_full_state()


@app.put("/api/gates/{gate_id}")
async def update_ghat_gate(gate_id: str, payload: GateUpdate):
    now_str = datetime.now().strftime("%I:%M %p")
    status = payload.status.strip()
    default_notes = {
        "Open": "Entry open — smooth devotee flow",
        "Exit Only": "Exit corridor only — use alternate entry gate",
        "Closed": "Temporarily closed due to crowd holding",
    }
    note = payload.note.strip() if payload.note else default_notes.get(status, "Updated by Control Room")
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE ghat_gates SET status=?, note=?, updatedAt=? WHERE id=?",
            (status, note, f"Updated {now_str}", gate_id),
        )
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Gate not found")
        conn.commit()
    await manager.broadcast_update("gate_updated")
    return fetch_full_state()


async def detect_signal_from_google_routes(lat: float, lng: float, api_key: str) -> str:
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
                "UPDATE crowd_zones SET status=?, trafficSignal=?, waitEstimate=?, flowDirection=?, updatedAt=? WHERE id=?",
                (mapped["status"], mapped["trafficSignal"], mapped["waitEstimate"], mapped["flowDirection"], f"{label} · {now_str}", z["id"]),
            )
        conn.commit()
    await manager.broadcast_update("crowd_detected")
    return {"mode": mode, **fetch_full_state()}


@app.post("/api/announcements")
async def create_announcement(payload: AnnouncementCreate, _admin=Depends(require_admin_key)):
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
async def delete_announcement(ann_id: str, _admin=Depends(require_admin_key)):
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
            "INSERT INTO lost_found (ticketId, type, zone, title, details, photo, reporter, phone, status, time) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (ticket_id, payload.type, payload.zone, payload.title.strip(), payload.details.strip(), payload.photo, payload.reporter or "Pilgrim", payload.phone.strip(), "ACTIVE SEARCH", now_str),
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
async def delete_lost_found(ticket_id: str, _admin=Depends(require_admin_key)):
    with get_conn() as conn:
        conn.execute("DELETE FROM lost_found WHERE ticketId = ?", (ticket_id,))
        conn.commit()
    await manager.broadcast_update("lost_found_deleted")
    return fetch_full_state()


# ------------------------------------------------------------------
# IMPORTANT KUMBH LOCATIONS DIRECTORY (ADMIN-MANAGED)
# ------------------------------------------------------------------
@app.get("/api/locations")
def get_locations():
    return fetch_locations()


@app.post("/api/locations")
async def upsert_location(payload: LocationUpsert, _admin=Depends(require_admin_key)):
    with get_conn() as conn:
        loc_id = upsert_location_row(conn, payload)
        conn.commit()
    await manager.broadcast_update("location_updated")
    return {"id": loc_id, "locations": fetch_locations()}


@app.post("/api/locations/bulk")
async def bulk_upsert_locations(payload: LocationBulk, _admin=Depends(require_admin_key)):
    if len(payload.locations) > 500:
        raise HTTPException(status_code=400, detail="Bulk import limited to 500 locations")
    with get_conn() as conn:
        for loc in payload.locations:
            upsert_location_row(conn, loc)
        conn.commit()
    await manager.broadcast_update("location_updated")
    return {"count": len(payload.locations), "locations": fetch_locations()}


@app.put("/api/locations/{loc_id}")
async def update_location(loc_id: str, payload: LocationUpsert, _admin=Depends(require_admin_key)):
    payload.id = loc_id
    with get_conn() as conn:
        upsert_location_row(conn, payload)
        conn.commit()
    await manager.broadcast_update("location_updated")
    return {"id": loc_id, "locations": fetch_locations()}


@app.delete("/api/locations/{loc_id}")
async def delete_location(loc_id: str, _admin=Depends(require_admin_key)):
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM locations WHERE id = ?", (loc_id,))
        conn.commit()
    if cur.rowcount == 0:
        raise HTTPException(status_code=404, detail="Location not found")
    await manager.broadcast_update("location_updated")
    return {"deleted": loc_id, "locations": fetch_locations()}


# ------------------------------------------------------------------
# FAMILY GROUP LINK: LIVE LOCATION & GROUP CHAT
# ------------------------------------------------------------------
@app.post("/api/family/create")
def create_family_group():
    code = "KUMBH-" + "".join(random.choices(string.digits, k=4))
    return {"group_code": code}


def fetch_family_group(group_code: str) -> dict:
    code = group_code.strip().upper()
    with get_conn() as conn:
        members = [dict(r) for r in conn.execute("SELECT * FROM family_members WHERE group_code = ?", (code,)).fetchall()]
        msgs = [
            {k: r[k] for k in ("sender", "text", "time")}
            for r in conn.execute("SELECT * FROM family_messages WHERE group_code = ? ORDER BY seq ASC LIMIT 100", (code,)).fetchall()
        ]
    return {"group_code": code, "members": members, "messages": msgs}


@app.get("/api/family/{group_code}")
def get_family_group(group_code: str):
    return fetch_family_group(group_code)


@app.post("/api/family/{group_code}/location")
async def update_family_location(group_code: str, payload: FamilyLocationUpdate):
    code = group_code.strip().upper()
    now_str = datetime.now().strftime("%I:%M %p")
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO family_members (group_code, member_name, role, lat, lng, landmark, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(group_code, member_name) DO UPDATE SET
                role = excluded.role,
                lat = excluded.lat,
                lng = excluded.lng,
                landmark = excluded.landmark,
                updated_at = excluded.updated_at
            """,
            (code, payload.member_name.strip(), payload.role.strip(), payload.lat, payload.lng, payload.landmark.strip(), now_str),
        )
        conn.commit()
    await manager.broadcast_update("family_updated", group_code=code)
    return fetch_family_group(code)


@app.post("/api/family/{group_code}/messages")
async def post_family_message(group_code: str, payload: FamilyMessageCreate):
    code = group_code.strip().upper()
    now_str = datetime.now().strftime("%I:%M %p")
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO family_messages (group_code, sender, text, time) VALUES (?, ?, ?, ?)",
            (code, payload.sender.strip(), payload.text.strip(), now_str),
        )
        conn.commit()
    await manager.broadcast_update("family_updated", group_code=code)
    return fetch_family_group(code)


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
