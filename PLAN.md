# Webhook Receiver and Tracker — Implementation Plan

## 1. Goal

Build a reliable webhook ingestion service that authenticates incoming requests, persists deliveries before acknowledging them, processes them asynchronously, retries transient failures, and exposes event status and replay APIs.

## 2. Technology choices

- **Python 3.11+**
- **FastAPI** for HTTP endpoints and application lifecycle
- **SQLite** for a zero-setup local persistence layer (WAL mode enabled)
- **asyncio** for the in-process background polling worker
- **Uvicorn** as the ASGI server
- **pytest / FastAPI TestClient** for acceptance tests (recommended next step)

SQLite is suitable for a single-instance starter deployment. For multiple API/worker replicas, move persistence to PostgreSQL and use a distributed queue or database-backed worker coordination.

## 3. Components

### A. Provider authentication adapters

- Read provider secrets only from environment variables.
- GitHub adapter: validate `X-Hub-Signature-256` as `sha256=<hex HMAC>` over the exact raw request bytes.
- Generic HMAC adapter: validate `X-Signature-256` (or `X-Hub-Signature-256`) over raw bytes.
- GitLab adapter: compare `X-Gitlab-Token` with the configured shared token using `hmac.compare_digest`.
- Reject missing/invalid authentication with HTTP `401`.
- Never log secrets or signature values.

### B. Ingestion endpoint

`POST /webhooks/{provider}`:

1. Read the raw body once.
2. Authenticate before parsing or persisting.
3. Read the delivery ID from the provider-specific header.
4. Insert the event with a unique `(provider, delivery_id)` constraint.
5. If it is a duplicate, do not create another event.
6. Return HTTP `202` after durable storage; processing happens independently.

### C. Persistence

Store:
- Provider and delivery ID
- Raw request body and parsed JSON payload
- Status and timestamps
- Attempt counter, next retry time, and last error
- Individual attempt records with start/end times and outcome

### D. Background worker

- Atomically claim due `RECEIVED` or `FAILED` events.
- Transition the event to `PROCESSING`.
- Record each attempt.
- Call the provider handler.
- On success, transition to `DONE`.
- On failure, transition to `FAILED` and schedule exponential backoff plus random jitter.
- After `MAX_ATTEMPTS`, transition to `DEAD`.

### E. Event API

- `GET /events`: filter by provider, status, and delivery ID; paginate with limit/offset.
- `GET /events/{id}`: return event metadata and complete attempt history.
- `POST /events/{id}/replay`: re-queue only a `DEAD` event while preserving historical attempts.

### F. Metrics

`GET /metrics` returns counts for received, done, failed, and dead events. `PROCESSING` is also included as a useful operational count.

## 4. Status lifecycle

Normal success:

`RECEIVED → PROCESSING → DONE`

Retryable failure:

`RECEIVED → PROCESSING → FAILED → PROCESSING → ...`

Exhausted retries:

`... → PROCESSING → DEAD`

Manual replay:

`DEAD → RECEIVED → PROCESSING → ...`

## 5. Delivery and reliability decisions

- **Raw-body verification:** Never parse and re-serialize JSON before signature verification.
- **Constant-time comparison:** Use `hmac.compare_digest` for HMAC signatures and shared tokens.
- **Idempotency:** A database uniqueness constraint on `(provider, delivery_id)` is the final guard against duplicate deliveries.
- **Fast acknowledgement:** The request path only authenticates and persists; it does not run business logic.
- **Retry schedule:** `min(base_delay * 2^(attempt-1), max_delay) + random jitter`.
- **Replay history:** Attempt rows are retained. The current retry counter is reset for the new replay cycle.

## 6. Suggested project layout

```text
webhook_receiver_tracker/
├── app.py
├── requirements.txt
├── .env.example
├── README.md
└── PLAN.md
```

## 7. Acceptance checklist

- [ ] Valid GitHub-style HMAC signature is accepted.
- [ ] Changing one byte in the body invalidates the signature.
- [ ] Verification uses the raw request bytes.
- [ ] Invalid/missing authentication returns `401`.
- [ ] Repeated delivery ID creates one event and one processing run.
- [ ] A handler failing twice then succeeding records three attempts and ends `DONE`.
- [ ] A handler that always fails ends `DEAD` after `MAX_ATTEMPTS`.
- [ ] A dead event can be replayed and its prior attempt history remains available.
- [ ] Secrets are read from environment variables and are never logged.

## 8. Stretch goals / production hardening

The starter includes the GitHub and GitLab authentication adapters and a metrics endpoint. The following are deliberate follow-on tasks:

1. **Per-source rate limiting:** Add a Redis-backed token bucket keyed by provider/source. Do not rely on per-process memory when running multiple replicas.
2. **Repository ordering:** Partition work by repository and claim only the oldest unfinished event in each partition. Use a database lock/advisory lock or queue partition to preserve ordering across workers.
3. **Multi-instance workers:** Replace the in-process worker with a durable queue (e.g. Redis Streams, RabbitMQ, or cloud queue) or PostgreSQL `SKIP LOCKED` worker.
4. **Operational controls:** Add structured logs with event IDs (never secrets), tracing, alerting, retention policies, and dead-letter dashboards.
5. **Payload limits:** Configure a maximum request body size at the reverse proxy and application boundary.
6. **Schema evolution:** Add migrations (Alembic) when moving beyond the starter SQLite schema.
