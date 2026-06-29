import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse


DB_PATH = Path(os.environ.get("TELEMETRY_DB", "telemetry.db"))
DASHBOARD_PATH = Path(__file__).with_name("dashboard.html")
TEN_SECOND_BUCKET = 10
TRANSPARENT_GIF = (
    b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff"
    b"!\xf9\x04\x01\x00\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01"
    b"\x00\x00\x02\x02D\x01\x00;"
)

NO_CACHE_HEADERS = {
    "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
    "Pragma": "no-cache",
}

app = FastAPI(title="Power BI Report Telemetry Spike")
db_lock = threading.Lock()
sse_clients: set[asyncio.Queue[dict[str, Any]]] = set()
sse_clients_lock = asyncio.Lock()


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def open_db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def init_db() -> None:
    with open_db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS raw_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                dedup_key TEXT NOT NULL,
                schema_version TEXT,
                tenant_id TEXT,
                workspace_id TEXT,
                report_id TEXT,
                page TEXT,
                event_type TEXT,
                user TEXT,
                ctx TEXT,
                nonce TEXT,
                received_at TEXT NOT NULL,
                is_duplicate INTEGER NOT NULL DEFAULT 0,
                raw_query TEXT NOT NULL,
                user_agent TEXT,
                remote_ip TEXT
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_raw_events_received_at ON raw_events(received_at)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_raw_events_dedup_key ON raw_events(dedup_key)"
        )
        conn.commit()


def row_to_event(row: sqlite3.Row) -> dict[str, Any]:
    event = dict(row)
    event["is_duplicate"] = bool(event["is_duplicate"])
    return event


def build_dedup_key(values: dict[str, str | None], bucket: int) -> str:
    parts = [
        values.get("report_id") or "",
        values.get("page") or "",
        values.get("event_type") or "",
        values.get("user") or "",
        values.get("ctx") or "",
        str(bucket),
    ]
    return "|".join(parts)


def store_event(request: Request) -> dict[str, Any]:
    received = utc_now()
    bucket = int(time.time() // TEN_SECOND_BUCKET * TEN_SECOND_BUCKET)
    query = request.query_params
    values = {
        "schema_version": query.get("v"),
        "tenant_id": query.get("tenant_id"),
        "workspace_id": query.get("workspace_id"),
        "report_id": query.get("report_id"),
        "page": query.get("page"),
        "event_type": query.get("event_type"),
        "user": query.get("user"),
        "ctx": query.get("ctx"),
        "nonce": query.get("nonce"),
    }
    dedup_key = build_dedup_key(values, bucket)
    raw_query = json.dumps(list(query.multi_items()), separators=(",", ":"))

    remote_ip = request.client.host if request.client else None
    event_id = str(uuid.uuid4())

    with db_lock:
        conn = open_db()
        try:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT 1 FROM raw_events WHERE dedup_key = ? LIMIT 1", (dedup_key,)
            ).fetchone()
            is_duplicate = existing is not None
            cursor = conn.execute(
                """
                INSERT INTO raw_events (
                    event_id,
                    dedup_key,
                    schema_version,
                    tenant_id,
                    workspace_id,
                    report_id,
                    page,
                    event_type,
                    user,
                    ctx,
                    nonce,
                    received_at,
                    is_duplicate,
                    raw_query,
                    user_agent,
                    remote_ip
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    dedup_key,
                    values["schema_version"],
                    values["tenant_id"],
                    values["workspace_id"],
                    values["report_id"],
                    values["page"],
                    values["event_type"],
                    values["user"],
                    values["ctx"],
                    values["nonce"],
                    iso_utc(received),
                    int(is_duplicate),
                    raw_query,
                    request.headers.get("user-agent"),
                    remote_ip,
                ),
            )
            row = conn.execute(
                "SELECT * FROM raw_events WHERE id = ?", (cursor.lastrowid,)
            ).fetchone()
            conn.commit()
            if row is None:
                raise RuntimeError("Inserted event could not be read back")
            return row_to_event(row)
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


def count_events() -> tuple[int, int]:
    threshold = iso_utc(utc_now() - timedelta(minutes=5))
    with open_db() as conn:
        total = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]
        recent = conn.execute(
            "SELECT COUNT(*) FROM raw_events WHERE received_at >= ?", (threshold,)
        ).fetchone()[0]
    return int(total), int(recent)


def recent_events(limit: int) -> list[dict[str, Any]]:
    bounded_limit = max(1, min(limit, 500))
    with open_db() as conn:
        rows = conn.execute(
            "SELECT * FROM raw_events ORDER BY id DESC LIMIT ?", (bounded_limit,)
        ).fetchall()
    return [row_to_event(row) for row in rows]


def dashboard_stats() -> dict[str, Any]:
    threshold = iso_utc(utc_now() - timedelta(minutes=5))
    with open_db() as conn:
        total = conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]
        recent = conn.execute(
            "SELECT COUNT(*) FROM raw_events WHERE received_at >= ?", (threshold,)
        ).fetchone()[0]
        duplicates = conn.execute(
            "SELECT COUNT(*) FROM raw_events WHERE is_duplicate = 1"
        ).fetchone()[0]
        latest = conn.execute(
            "SELECT * FROM raw_events ORDER BY id DESC LIMIT 1"
        ).fetchone()

    latest_event = row_to_event(latest) if latest is not None else None
    return {
        "total_events": int(total),
        "events_last_5_minutes": int(recent),
        "duplicate_events": int(duplicates),
        "latest_event": latest_event,
    }


async def publish_event(event: dict[str, Any]) -> None:
    async with sse_clients_lock:
        clients = list(sse_clients)

    for queue in clients:
        try:
            queue.put_nowait(event)
        except asyncio.QueueFull:
            pass


@app.on_event("startup")
def startup() -> None:
    init_db()


@app.get("/health")
def health() -> dict[str, Any]:
    total, last_5_minutes = count_events()
    return {
        "status": "ok",
        "total_events": total,
        "events_last_5_minutes": last_5_minutes,
    }


@app.get("/pixel")
async def pixel(request: Request) -> Response:
    try:
        event = store_event(request)
        try:
            await publish_event(event)
        except Exception:
            pass
    except Exception:
        pass

    return Response(
        content=TRANSPARENT_GIF,
        media_type="image/gif",
        headers=NO_CACHE_HEADERS,
    )


@app.get("/favicon.ico", include_in_schema=False)
def favicon() -> Response:
    return Response(status_code=204)


@app.get("/dashboard")
def dashboard() -> FileResponse:
    return FileResponse(DASHBOARD_PATH, media_type="text/html")


@app.get("/dashboard/stats")
def dashboard_stats_endpoint() -> dict[str, Any]:
    return dashboard_stats()


@app.get("/events")
def events(limit: int = 50) -> JSONResponse:
    return JSONResponse(content=recent_events(limit))


@app.get("/events/stream")
async def events_stream() -> StreamingResponse:
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
    async with sse_clients_lock:
        sse_clients.add(queue)

    async def stream():
        try:
            yield ": connected\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15)
                    payload = json.dumps(event, separators=(",", ":"))
                    yield f"event: raw_event\ndata: {payload}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            async with sse_clients_lock:
                sse_clients.discard(queue)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
