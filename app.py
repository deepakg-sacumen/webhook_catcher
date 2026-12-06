"""
Webhook Receiver and Tracker.

Run:
    uvicorn app:app --host 0.0.0.0 --port 8000 --workers 1

This starter intentionally uses one process and SQLite. For multi-replica
production deployments, use PostgreSQL plus a distributed worker/queue.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import random
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("webhook_tracker")

DATABASE_PATH = os.getenv("DATABASE_PATH", "./webhooks.db")
MAX_ATTEMPTS = max(1, int(os.getenv("MAX_ATTEMPTS", "5")))
BASE_BACKOFF_SECONDS = max(0.01, float(os.getenv("BASE_BACKOFF_SECONDS", "1")))
MAX_BACKOFF_SECONDS = max(BASE_BACKOFF_SECONDS, float(os.getenv("MAX_BACKOFF_SECONDS", "300")))
BACKOFF_JITTER_SECONDS = max(0.0, float(os.getenv("BACKOFF_JITTER_SECONDS", "1")))
WORKER_POLL_SECONDS = max(0.05, float(os.getenv("WORKER_POLL_SECONDS", "0.5")))

VALID_STATUSES = {"RECEIVED", "PROCESSING", "DONE", "FAILED", "DEAD"}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def db_connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DATABASE_PATH, timeout=10, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 10000")
    return conn


def init_db() -> None:
    db_path = Path(DATABASE_PATH)
    if str(db_path) != ":memory:":
        db_path.parent.mkdir(parents=True, exist_ok=True)
    with db_connect() as conn:
        conn.execute("PRAGMA journal_mode = WAL")
        # Add result column to existing databases that don't have it
        try:
            conn.execute("ALTER TABLE events ADD COLUMN result TEXT")
        except sqlite3.OperationalError:
            # Column already exists
            pass
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider TEXT NOT NULL,
                delivery_id TEXT NOT NULL,
                raw_body BLOB NOT NULL,
                payload_json TEXT,
                status TEXT NOT NULL CHECK(status IN
                    ('RECEIVED','PROCESSING','DONE','FAILED','DEAD')),
                attempts_count INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                next_attempt_at REAL NOT NULL,
                last_error TEXT,
                result TEXT,
                UNIQUE(provider, delivery_id)
            );

            CREATE INDEX IF NOT EXISTS idx_events_due
                ON events(status, next_attempt_at, id);
            CREATE INDEX IF NOT EXISTS idx_events_provider_status
                ON events(provider, status, id);

            CREATE TABLE IF NOT EXISTS attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
                cycle_attempt INTEGER NOT NULL,
                attempt_number INTEGER NOT NULL,
                status TEXT NOT NULL,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                error TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_attempts_event
                ON attempts(event_id, id);
            """
        )


def _secret_for(provider: str) -> str | None:
    env_name = f"{re.sub(r'[^A-Za-z0-9]', '_', provider).upper()}_WEBHOOK_SECRET"
    return os.getenv(env_name)


def verify_request(provider: str, headers: Any, raw_body: bytes) -> bool:
    """Authenticate raw bytes. Never parse/re-serialize before this function."""
    provider_key = provider.lower()

    if provider_key == "gitlab":
        secret = os.getenv("GITLAB_WEBHOOK_SECRET")
        supplied = headers.get("X-Gitlab-Token", "")
        return bool(secret and supplied and hmac.compare_digest(secret, supplied))

    secret = _secret_for(provider)
    if not secret:
        return False

    supplied = (
        headers.get("X-Hub-Signature-256", "")
        if provider_key == "github"
        else headers.get("X-Signature-256", "") or headers.get("X-Hub-Signature-256", "")
    )
    if not supplied.startswith("sha256="):
        return False

    expected = "sha256=" + hmac.new(
        secret.encode("utf-8"), raw_body, hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, supplied)


def delivery_id_for(provider: str, headers: Any) -> str | None:
    if provider.lower() == "github":
        return headers.get("X-GitHub-Delivery")
    if provider.lower() == "gitlab":
        return headers.get("X-Gitlab-Event-UUID") or headers.get("X-Delivery-ID")
    return headers.get("X-Delivery-ID")


def process_webhook(event: dict[str, Any]) -> str | None:
    """
    Replace this function with your domain handler.

    Raise an exception for retryable failures. Returning normally marks DONE.
    Optionally return a result string that will be stored and visible via
    GET /events/{event_id}. Keep side effects idempotent using
    event["delivery_id"] as a key.

    Example: fail when payload action is "closed" to simulate retryable failures.
    """
    logger.info(
        "Processed webhook event_id=%s provider=%s delivery_id=%s",
        event["id"], event["provider"], event["delivery_id"],
    )
    payload = event["payload"] or {}
    if payload.get("action") == "closed":
        raise RuntimeError("Simulated failure: closed action is not supported yet")
    return f"processed {payload.get('action', 'unknown')} for {payload.get('repository', {}).get('full_name', 'unknown')}"


Handler = Callable[[dict[str, Any]], str | None]
HANDLERS: dict[str, Handler] = {}


def register_handler(provider: str, handler: Handler) -> None:
    """Register a provider-specific handler before the application starts."""
    HANDLERS[provider.lower()] = handler


def _safe_error(exc: Exception) -> str:
    # Do not include request headers or secrets. Keep database error text bounded.
    return f"{type(exc).__name__}: {str(exc)[:500]}"


def _claim_one() -> dict[str, Any] | None:
    now = time.time()
    conn = db_connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            """
            SELECT * FROM events
            WHERE status IN ('RECEIVED', 'FAILED') AND next_attempt_at <= ?
            ORDER BY id
            LIMIT 1
            """,
            (now,),
        ).fetchone()
        if row is None:
            conn.commit()
            return None

        new_cycle_attempt = int(row["attempts_count"]) + 1
        changed = conn.execute(
            """
            UPDATE events
            SET status='PROCESSING', attempts_count=?, updated_at=?
            WHERE id=? AND status IN ('RECEIVED','FAILED')
            """,
            (new_cycle_attempt, utc_now(), row["id"]),
        ).rowcount
        if changed != 1:
            conn.rollback()
            return None

        global_attempt_number = conn.execute(
            "SELECT COUNT(*) FROM attempts WHERE event_id=?", (row["id"],)
        ).fetchone()[0] + 1
        cur = conn.execute(
            """
            INSERT INTO attempts
                (event_id, cycle_attempt, attempt_number, status, started_at)
            VALUES (?, ?, ?, 'PROCESSING', ?)
            """,
            (row["id"], new_cycle_attempt, global_attempt_number, utc_now()),
        )
        attempt_id = cur.lastrowid
        conn.commit()

        try:
            payload = json.loads(bytes(row["raw_body"]).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            payload = None

        return {
            "id": row["id"],
            "provider": row["provider"],
            "delivery_id": row["delivery_id"],
            "payload": payload,
            "attempt_id": attempt_id,
            "cycle_attempt": new_cycle_attempt,
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _finish_success(event: dict[str, Any]) -> None:
    now = utc_now()
    result = event.get("result")
    with db_connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE attempts SET status='DONE', finished_at=? WHERE id=?",
            (now, event["attempt_id"]),
        )
        conn.execute(
            """
            UPDATE events SET status='DONE', updated_at=?, next_attempt_at=0,
                last_error=NULL, result=? WHERE id=? AND status='PROCESSING'
            """,
            (now, result, event["id"]),
        )
        conn.commit()


def _finish_failure(event: dict[str, Any], exc: Exception) -> None:
    now = utc_now()
    error = _safe_error(exc)
    attempt_no = int(event["cycle_attempt"])

    if attempt_no >= MAX_ATTEMPTS:
        status = "DEAD"
        next_at = 0.0
    else:
        status = "FAILED"
        exponential = min(
            BASE_BACKOFF_SECONDS * (2 ** (attempt_no - 1)),
            MAX_BACKOFF_SECONDS,
        )
        delay = exponential + random.uniform(0, BACKOFF_JITTER_SECONDS)
        next_at = time.time() + delay

    with db_connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            UPDATE attempts SET status=?, finished_at=?, error=? WHERE id=?
            """,
            (status, now, error, event["attempt_id"]),
        )
        conn.execute(
            """
            UPDATE events SET status=?, updated_at=?, next_attempt_at=?,
                last_error=? WHERE id=? AND status='PROCESSING'
            """,
            (status, now, next_at, error, event["id"]),
        )
        conn.commit()

    logger.warning(
        "Webhook processing failed event_id=%s attempt=%s status=%s error=%s",
        event["id"], attempt_no, status, error,
    )


async def worker_loop() -> None:
    while True:
        event = await asyncio.to_thread(_claim_one)
        if event is None:
            await asyncio.sleep(WORKER_POLL_SECONDS)
            continue
        try:
            handler = HANDLERS.get(event["provider"], process_webhook)
            result = await asyncio.to_thread(handler, event)
            event["result"] = result
        except Exception as exc:
            await asyncio.to_thread(_finish_failure, event, exc)
        else:
            await asyncio.to_thread(_finish_success, event)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    worker_task = asyncio.create_task(worker_loop(), name="webhook-worker")
    app.state.worker_task = worker_task
    try:
        yield
    finally:
        worker_task.cancel()
        try:
            await worker_task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title="Webhook Receiver and Tracker",
    version="1.0.0",
    description="Authenticated, durable webhook ingestion with retries and replay.",
    lifespan=lifespan,
)


@app.post("/webhooks/{provider}", status_code=202)
async def receive_webhook(provider: str, request: Request):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", provider):
        raise HTTPException(status_code=400, detail="Invalid provider")

    raw_body = await request.body()
    if not verify_request(provider, request.headers, raw_body):
        raise HTTPException(status_code=401, detail="Invalid webhook authentication")

    delivery_id = delivery_id_for(provider, request.headers)
    if not delivery_id:
        raise HTTPException(status_code=400, detail="Missing delivery ID")

    try:
        payload_json = json.dumps(
            json.loads(raw_body.decode("utf-8")),
            separators=(",", ":"),
            ensure_ascii=False,
        )
    except (UnicodeDecodeError, json.JSONDecodeError):
        payload_json = None

    now = utc_now()
    conn = db_connect()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO events
                (provider, delivery_id, raw_body, payload_json, status,
                 attempts_count, created_at, updated_at, next_attempt_at)
            VALUES (?, ?, ?, ?, 'RECEIVED', 0, ?, ?, ?)
            """,
            (provider.lower(), delivery_id, sqlite3.Binary(raw_body),
             payload_json, now, now, time.time()),
        )
        inserted = cur.rowcount == 1
        row = conn.execute(
            "SELECT id, status FROM events WHERE provider=? AND delivery_id=?",
            (provider.lower(), delivery_id),
        ).fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        logger.exception("Webhook persistence failed provider=%s", provider.lower())
        raise HTTPException(status_code=500, detail="Could not persist webhook")
    finally:
        conn.close()

    return JSONResponse(
        status_code=202,
        content={
            "event_id": row["id"],
            "status": row["status"],
            "duplicate": not inserted,
        },
    )


@app.get("/events")
def list_events(
    provider: str | None = None,
    status: str | None = None,
    delivery_id: str | None = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    if status and status.upper() not in VALID_STATUSES:
        raise HTTPException(status_code=400, detail="Invalid status")
    clauses: list[str] = []
    params: list[Any] = []
    if provider:
        clauses.append("provider=?")
        params.append(provider.lower())
    if status:
        clauses.append("status=?")
        params.append(status.upper())
    if delivery_id:
        clauses.append("delivery_id=?")
        params.append(delivery_id)

    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with db_connect() as conn:
        total = conn.execute(
            "SELECT COUNT(*) FROM events" + where, params
        ).fetchone()[0]
        rows = conn.execute(
            """
            SELECT id, provider, delivery_id, status, attempts_count,
                   created_at, updated_at, next_attempt_at, last_error
            FROM events
            """ + where + " ORDER BY id DESC LIMIT ? OFFSET ?",
            params + [limit, offset],
        ).fetchall()
    return {
        "total": total,
        "limit": limit,
        "offset": offset,
        "events": [dict(row) for row in rows],
    }


@app.get("/events/{event_id}")
def get_event(event_id: int):
    with db_connect() as conn:
        row = conn.execute(
            """
            SELECT id, provider, delivery_id, status, attempts_count,
                   created_at, updated_at, next_attempt_at, last_error, result
            FROM events WHERE id=?
            """,
            (event_id,),
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Event not found")
        attempts = conn.execute(
            """
            SELECT id, cycle_attempt, attempt_number, status,
                   started_at, finished_at, error
            FROM attempts WHERE event_id=? ORDER BY id
            """,
            (event_id,),
        ).fetchall()
    result = dict(row)
    result["attempts"] = [dict(attempt) for attempt in attempts]
    return result


@app.post("/events/{event_id}/replay", status_code=202)
def replay_event(event_id: int):
    with db_connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT id, status FROM events WHERE id=?", (event_id,)
        ).fetchone()
        if row is None:
            conn.rollback()
            raise HTTPException(status_code=404, detail="Event not found")
        if row["status"] != "DEAD":
            conn.rollback()
            raise HTTPException(
                status_code=409, detail="Only DEAD events can be replayed"
            )
        conn.execute(
            """
            UPDATE events SET status='RECEIVED', attempts_count=0,
                next_attempt_at=?, updated_at=?, last_error=NULL
            WHERE id=?
            """,
            (time.time(), utc_now(), event_id),
        )
        conn.commit()
    return {"event_id": event_id, "status": "RECEIVED", "replayed": True}


@app.get("/metrics")
def metrics():
    with db_connect() as conn:
        rows = conn.execute(
            "SELECT status, COUNT(*) AS count FROM events GROUP BY status"
        ).fetchall()
    counts = {status.lower(): 0 for status in VALID_STATUSES}
    counts.update({row["status"].lower(): row["count"] for row in rows})
    return counts
