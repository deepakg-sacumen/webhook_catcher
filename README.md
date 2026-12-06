# Webhook Receiver and Tracker

A FastAPI service that securely receives webhooks, stores them before acknowledging, processes them in a background worker, retries failures, and tracks delivery history.

## Features

- `POST /webhooks/{provider}` with raw-body authentication.
- GitHub-style `X-Hub-Signature-256` HMAC-SHA256 verification.
- Generic HMAC support through `X-Signature-256`.
- GitLab-style `X-Gitlab-Token` shared-token verification.
- Constant-time comparisons using `hmac.compare_digest`.
- Durable event storage and duplicate-delivery protection.
- Background processing with exponential backoff and jitter.
- Status lifecycle: `RECEIVED → PROCESSING → DONE | FAILED | DEAD`.
- Event list/detail APIs and dead-event replay.
- Metrics endpoint.
- Processing result storage (visible via `GET /events/{id}`).

---

## 1. Requirements

- Python 3.11 or newer
- pip

---

## 2. Setup

```bash
cd /home/deepakg/Documents/AI_Hackathon
python -m venv .venv
source .venv/bin/activate       # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

Set real secrets in your shell or in your deployment environment. The application does not automatically load `.env`; use your process manager/container environment injection (or add `python-dotenv` if desired).

Example:

```bash
export GITHUB_WEBHOOK_SECRET='replace-with-a-long-random-secret'
export GITLAB_WEBHOOK_SECRET='replace-with-a-long-random-token'
export DATABASE_PATH='./webhooks.db'
export MAX_ATTEMPTS='5'
```

---

## 3. Run the Application

**Terminal 1 — Start the server:**

```bash
export GITHUB_WEBHOOK_SECRET='local-test-secret'
uvicorn app:app --host 127.0.0.1 --port 8000 --workers 1
```

The SQLite database is created automatically at `DATABASE_PATH` (default: `./webhooks.db`).

**Important:** Run with `--workers 1` for SQLite. Multiple workers with a single SQLite file are not supported.

---

## 4. Test Sender

`sender.py` is a command-line client that signs a JSON payload exactly as it sends it. It uses the same shared secret configured on the listener.

**Terminal 2 — Send a valid GitHub-style webhook:**

```bash
export GITHUB_WEBHOOK_SECRET='local-test-secret'
python sender.py --provider github
```

**Send with a custom payload:**

```bash
python sender.py --provider github --payload '{"action":"opened","repository":{"full_name":"acme/example"}}'
```

**Send the same delivery ID twice (tests idempotency):**

```bash
python sender.py --provider github --duplicate --delivery-id demo-delivery-001
```

**Tamper the body after signing (should return 401):**

```bash
python sender.py --provider github --tamper
```

**GitLab shared-token test:**

```bash
export GITLAB_WEBHOOK_SECRET='local-gitlab-token'
python sender.py --provider gitlab
```

**Generic provider test:**

```bash
export GENERIC_WEBHOOK_SECRET='local-generic-secret'
python sender.py --provider generic
```

The sender never prints the secret or signature. Prefer environment variables over `--secret`, because command-line arguments can be visible in local process listings or shell history.

---

## 5. Example Walkthroughs

### Example A: Successful Webhook (action: "opened")

**Send:**

```bash
export GITHUB_WEBHOOK_SECRET='local-test-secret'
python sender.py --provider github --payload '{"action":"opened","repository":{"full_name":"acme/example"}}'
```

**Response:**
```
Send 1/1: HTTP 202
{"event_id":4,"status":"RECEIVED","duplicate":false}
```

**Check the event (after a few seconds for the worker to process):**

```bash
curl http://127.0.0.1:8000/events/4
```

**Response:**
```json
{
  "id": 4,
  "provider": "github",
  "delivery_id": "...",
  "status": "DONE",
  "attempts_count": 1,
  "result": "processed opened for acme/example",
  "last_error": null,
  "attempts": [
    {
      "id": 7,
      "cycle_attempt": 1,
      "attempt_number": 1,
      "status": "DONE",
      "started_at": "...",
      "finished_at": "...",
      "error": null
    }
  ]
}
```

The `result` field contains the return value from `process_webhook`.

---

### Example B: Failing Webhook (action: "closed")

The default `process_webhook` in `app.py` raises an exception when `payload.action == "closed"`, simulating a retryable failure.

**Send:**

```bash
export GITHUB_WEBHOOK_SECRET='local-test-secret'
python sender.py --provider github --payload '{"action":"closed","repository":{"full_name":"acme/demo"}}'
```

**Response:**
```
Send 1/1: HTTP 202
{"event_id":5,"status":"RECEIVED","duplicate":false}
```

**Wait ~30 seconds for all 5 retry attempts (exponential backoff: 1s, 2s, 4s, 8s, 16s), then check:**

```bash
curl http://127.0.0.1:8000/events/5
```

**Response:**
```json
{
  "id": 5,
  "provider": "github",
  "delivery_id": "...",
  "status": "DEAD",
  "attempts_count": 5,
  "result": null,
  "last_error": "RuntimeError: Simulated failure: closed action is not supported yet",
  "attempts": [
    {"id": 8, "cycle_attempt": 1, "attempt_number": 1, "status": "FAILED", "error": "RuntimeError: ...", ...},
    {"id": 9, "cycle_attempt": 2, "attempt_number": 2, "status": "FAILED", "error": "RuntimeError: ...", ...},
    {"id": 10, "cycle_attempt": 3, "attempt_number": 3, "status": "FAILED", "error": "RuntimeError: ...", ...},
    {"id": 11, "cycle_attempt": 4, "attempt_number": 4, "status": "FAILED", "error": "RuntimeError: ...", ...},
    {"id": 12, "cycle_attempt": 5, "attempt_number": 5, "status": "DEAD", "error": "RuntimeError: ...", ...}
  ]
}
```

All 5 attempts are recorded. Final status is `DEAD`.

---

### Example C: Duplicate Delivery (Idempotency)

**Send the same delivery ID twice:**

```bash
python sender.py --provider github --delivery-id dup-test-001 --payload '{"action":"opened","repository":{"full_name":"acme/first"}}'
python sender.py --provider github --delivery-id dup-test-001 --payload '{"action":"opened","repository":{"full_name":"acme/second"}}'
```

**First response:**
```json
{"event_id":6,"status":"RECEIVED","duplicate":false}
```

**Second response:**
```json
{"event_id":6,"status":"RECEIVED","duplicate":true}
```

Same `event_id` (6), `duplicate: true`. Only one event was created despite two requests. The unique constraint on `(provider, delivery_id)` prevents duplicates.

---

### Example D: Replay a Dead Event

After an event reaches `DEAD` status, you can replay it:

```bash
curl -X POST http://127.0.0.1:8000/events/5/replay
```

**Response:**
```json
{"event_id":5,"status":"RECEIVED","replayed":true}
```

The event resets to `RECEIVED` with `attempts_count: 0`. All historical attempt records are preserved. The worker will pick it up and try again.

---

## 6. API Endpoints

### Receive a webhook

`POST /webhooks/{provider}`

Returns `202 Accepted` after the event is stored. Duplicate deliveries also return `202`, with `duplicate: true`, and do not create a second processing run.

### List events

`GET /events?provider=github&status=FAILED&delivery_id=...&limit=50&offset=0`

Supported filters:
- `provider`
- `status`
- `delivery_id`
- `limit` (1–200)
- `offset` (0 or greater)

### Event detail and attempt history

`GET /events/{event_id}`

Returns event metadata, `result` field, and an `attempts` array. The raw body and secrets are not returned.

### Replay a dead event

`POST /events/{event_id}/replay`

Only `DEAD` events can be replayed. Replay resets the current retry-cycle counter, schedules the event immediately, and preserves all historical attempt records.

### Metrics

`GET /metrics`

Returns counts for `received`, `processing`, `done`, `failed`, and `dead`.

---

## 7. Processing Business Logic

The `process_webhook(event)` function in `app.py` is the integration point for your business logic. Replace its body with the work your application needs to perform.

It receives a dictionary containing:
- `id`
- `provider`
- `delivery_id`
- `payload` (parsed JSON, or `None` for non-JSON bodies)

Optionally return a string result that will be stored and visible via `GET /events/{id}`.

Raise an exception to mark an attempt as failed and trigger retry. Return normally to mark it `DONE`.

```python
def process_webhook(event: dict) -> str | None:
    payload = event["payload"] or {}
    action = payload.get("action")
    if action == "closed":
        raise RuntimeError("Simulated failure: closed action not supported")
    return f"processed {action} for {payload.get('repository', {}).get('full_name', 'unknown')}"
```

Keep handlers idempotent: a process can crash after an external side effect but before the database records success. Use the event ID or delivery ID as an idempotency key with downstream services.

---

## 8. Retry Behavior

Environment variables:

| Variable | Default | Meaning |
|---|---:|---|
| `DATABASE_PATH` | `./webhooks.db` | SQLite database file |
| `MAX_ATTEMPTS` | `5` | Maximum attempts per processing cycle |
| `BASE_BACKOFF_SECONDS` | `1` | Initial exponential backoff |
| `MAX_BACKOFF_SECONDS` | `300` | Backoff cap before jitter |
| `BACKOFF_JITTER_SECONDS` | `1` | Random jitter added to delay |
| `WORKER_POLL_SECONDS` | `0.5` | Worker polling interval |

The delay is `min(base * 2^(attempt-1), max) + uniform(0, jitter)`. For example, with a base of 1 second and no jitter, retry delays are 1, 2, 4, 8 seconds, and so on.

---

## 9. Status Lifecycle

- `RECEIVED`: stored and waiting for processing
- `PROCESSING`: claimed by the worker
- `DONE`: handler completed successfully
- `FAILED`: last attempt failed; retry is scheduled (or waiting)
- `DEAD`: retry limit reached; manual replay is required

Normal success: `RECEIVED → PROCESSING → DONE`

Retryable failure: `RECEIVED → PROCESSING → FAILED → PROCESSING → ...`

Exhausted retries: `... → PROCESSING → DEAD`

Manual replay: `DEAD → RECEIVED → PROCESSING → ...`

---

## 10. Idempotency

Idempotency is handled at three levels:

1. **Database-level:** The `events` table has a `UNIQUE(provider, delivery_id)` constraint. The ingestion endpoint uses `INSERT OR IGNORE`. A duplicate delivery is silently ignored and the existing event is returned with `"duplicate": true`.

2. **Worker-level:** The worker uses `BEGIN IMMEDIATE` with a conditional `UPDATE ... WHERE status IN ('RECEIVED','FAILED')`. Only one worker can claim an event at a time.

3. **Application-level:** Keep your `process_webhook` handler idempotent using `event["delivery_id"]` as a key for downstream services.

---

## 11. Important Deployment Notes

This is a runnable single-process starter, not a complete multi-node production deployment.

- The in-process worker starts with the FastAPI application. Run one Uvicorn worker for this SQLite starter (`--workers 1`).
- For multiple replicas, move to PostgreSQL and a distributed worker/queue.
- SQLite WAL and a transaction protect the local claim/deduplication path, but a single local database file is not a shared multi-host database.
- Put TLS termination and request-size limits at a reverse proxy.
- Do not log request headers, signature values, shared tokens, or full payloads.
- Add authentication/authorization to the event-management endpoints before exposing them publicly.
- Add per-source rate limiting and repository ordering before relying on those stretch requirements in production.

---

## 12. Quick Manual Check

1. Start the server.
2. Send a valid webhook via `sender.py`.
3. Query `GET /events` and inspect the event with `GET /events/{id}`.
4. Temporarily make `process_webhook` raise an exception to observe retries and eventual `DEAD`.
5. Replay the dead event using `POST /events/{id}/replay`.
6. Check `GET /metrics` for aggregate counts.

See [PLAN.md](PLAN.md) for architecture and acceptance checklist.