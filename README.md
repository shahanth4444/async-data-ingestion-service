# Asynchronous Data Ingestion & Processing Service

A production-ready, event-driven backend system demonstrating asynchronous data ingestion via a **Producer API** (FastAPI), message queuing via **RabbitMQ**, and reliable consumption with idempotent processing, retry logic, and dead-letter queue support via a **Consumer Service** (FastAPI + aio-pika), backed by **PostgreSQL**.

---

## Architectural Diagram

```
┌──────────────┐        POST /api/data/ingest
│   HTTP Client │──────────────────────────────────────┐
└──────────────┘                                        │
                                                        ▼
                                            ┌───────────────────────┐
                                            │     Producer API       │
                                            │   (FastAPI :8000)      │
                                            │                        │
                                            │  • Validates payload   │
                                            │  • Adds UUID + ts      │
                                            │  • Publishes to MQ     │
                                            └──────────┬────────────┘
                                                        │  AMQP publish
                                                        ▼
                                            ┌───────────────────────┐
                                            │      RabbitMQ          │
                                            │  data_ingest_queue     │
                                            │  data_ingest_dlq       │
                                            └──────────┬────────────┘
                                                        │  consume
                                                        ▼
                                            ┌───────────────────────┐
                                            │    Consumer Service    │
                                            │   (FastAPI :8001)      │
                                            │                        │
                                            │  • Deserialise JSON    │
                                            │  • Idempotency check   │
                                            │  • Transform data      │
                                            │  • Retry (exp backoff) │
                                            │  • DLQ on exhaustion   │
                                            └──────────┬────────────┘
                                                        │  INSERT
                                                        ▼
                                            ┌───────────────────────┐
                                            │      PostgreSQL        │
                                            │   processed_events     │
                                            └───────────────────────┘
```

---

## Project Structure

```
my-async-service/
├── producer-api/
│   ├── src/
│   │   ├── app.py                  # FastAPI app + /health
│   │   ├── config.py               # Env-var config
│   │   ├── logger.py               # JSON structured logger
│   │   ├── routes/
│   │   │   └── ingest.py           # POST /api/data/ingest
│   │   ├── services/
│   │   │   └── message_publisher.py # RabbitMQ publish (pika)
│   │   └── schemas/
│   │       └── data_ingest.py      # Pydantic request/response schemas
│   ├── tests/
│   │   ├── unit/test_publisher.py
│   │   └── integration/test_e2e_producer.py
│   ├── Dockerfile
│   ├── pytest.ini
│   ├── requirements.txt
│   └── .env.example
├── consumer-service/
│   ├── src/
│   │   ├── app.py                  # FastAPI app + /health + /api/dead-letters
│   │   ├── config.py               # Env-var config
│   │   ├── logger.py               # JSON structured logger
│   │   ├── services/
│   │   │   ├── message_consumer.py # aio-pika async consumer
│   │   │   ├── data_processor.py   # Transform + idempotency
│   │   │   └── db_repository.py    # asyncpg pool + DDL + CRUD
│   │   └── utils/
│   │       └── retry_logic.py      # Exponential backoff + DLQ routing
│   ├── tests/
│   │   ├── unit/test_processor.py
│   │   └── integration/test_e2e_consumer.py
│   ├── Dockerfile
│   ├── pytest.ini
│   ├── requirements.txt
│   └── .env.example
├── docker-compose.yml
└── README.md
```

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) ≥ 20.10
- [Docker Compose](https://docs.docker.com/compose/) ≥ 1.29 (or Docker Desktop)

---

## Setup & Running

### 1. Clone & enter the project

```bash
git clone <your-repo-url> my-async-service
cd my-async-service
```

### 2. One-command startup

```bash
docker compose up --build
```

All four services start in the correct dependency order thanks to health checks:

| Service | Port | Purpose |
|---|---|---|
| RabbitMQ | 5672 / 15672 | Message broker + management UI |
| PostgreSQL | 5432 | Persistent storage |
| Producer API | 8000 | Ingestion + deep health check |
| Consumer Service | 8001 | Processor + DLQ + Events + Stats API |


### 3. Verify all containers are healthy

```bash
docker compose ps
```

Expected status: `healthy` for all services.

---

## Environment Variables

Copy `.env.example` from each service directory for reference. All configuration is passed via Docker Compose `environment:` blocks.

### Producer API

| Variable | Default | Description |
|---|---|---|
| `MESSAGE_QUEUE_HOST` | `rabbitmq` | RabbitMQ hostname |
| `MESSAGE_QUEUE_PORT` | `5672` | RabbitMQ AMQP port |
| `MESSAGE_QUEUE_USER` | `guest` | RabbitMQ username |
| `MESSAGE_QUEUE_PASS` | `guest` | RabbitMQ password |
| `QUEUE_NAME` | `data_ingest_queue` | Target queue name |
| `DLQ_NAME` | `data_ingest_dlq` | Dead-letter queue name |
| `APP_HOST` | `0.0.0.0` | Bind address |
| `APP_PORT` | `8000` | Listen port |
| `LOG_LEVEL` | `INFO` | Logging level |

### Consumer Service

All of the above, plus:

| Variable | Default | Description |
|---|---|---|
| `DB_HOST` | `db` | PostgreSQL hostname |
| `DB_PORT` | `5432` | PostgreSQL port |
| `DB_USER` | `user` | DB username |
| `DB_PASSWORD` | `password` | DB password |
| `DB_NAME` | `processed_data` | Database name |
| `MAX_RETRIES` | `3` | Max processing retry attempts |
| `RETRY_BASE_DELAY` | `1.0` | Base delay in seconds for exponential backoff |
| `CONSUMER_API_PORT` | `8001` | Consumer HTTP API port |

---

## API Documentation

For the full OpenAPI specification and schema details, see [API_DOCS.md](file:///d:/GPTASK_3/API_DOCS.md).

### Producer API (`http://localhost:8000`)

Interactive docs: [http://localhost:8000/docs](http://localhost:8000/docs)

#### `GET /health`

Returns service health status.

```json
{"status": "ok", "service": "producer-api"}
```

#### `POST /api/data/ingest`

Validates payload, constructs envelope with `message_id` + `timestamp`, publishes to RabbitMQ, returns `202 Accepted`.

**Request Body:**

```json
{
  "user_id": "user123",
  "event_type": "page_view",
  "details": {
    "path": "/home",
    "duration_ms": 1500
  }
}
```

**Success Response (202):**

```json
{
  "status": "accepted",
  "message_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

**Validation Error (422):**

```json
{
  "detail": [
    {"loc": ["body", "user_id"], "msg": "field required", "type": "value_error.missing"}
  ]
}
```

---

### Consumer Service (`http://localhost:8001`)

Interactive docs: [http://localhost:8001/docs](http://localhost:8001/docs)

#### `GET /health`

```json
{"status": "ok", "service": "consumer-service"}
```

#### `GET /health/detailed`

Pings both PostgreSQL and RabbitMQ. Returns `200` if all healthy, `503` if any dependency is degraded.

---

#### `GET /api/dead-letters?limit=20`

Retrieves up to `limit` messages from the Dead-Letter Queue for inspection.

**Response (200):**

```json
{
  "count": 1,
  "messages": [
    {
      "original_message": {
        "message_id": "...",
        "timestamp": "...",
        "data": {...}
      },
      "error": "Connection refused",
      "dlq_timestamp": "2024-01-01T12:00:00.000000"
    }
  ]
}
```

---

#### `GET /api/data/events?limit=20&offset=0&event_type=<filter>`

Query all processed events from the database with optional filtering by event type and pagination.

```bash
curl "http://localhost:8001/api/data/events?limit=10&event_type=page_view"
```

#### `GET /api/data/stats`

Returns total count of processed events and a breakdown by event type.

```bash
curl http://localhost:8001/api/data/stats
```

---

## Verification with curl

### Ingest a valid event

```bash
curl -X POST http://localhost:8000/api/data/ingest \
  -H "Content-Type: application/json" \
  -d '{"user_id": "alice", "event_type": "login", "details": {"ip": "192.168.1.1"}}'
```

### Trigger a 422 with invalid payload

```bash
curl -X POST http://localhost:8000/api/data/ingest \
  -H "Content-Type: application/json" \
  -d '{"event_type": "login"}'
```

### Check the DLQ

```bash
curl http://localhost:8001/api/dead-letters?limit=10
```

### Deep health check

```bash
curl http://localhost:8000/health/detailed
curl http://localhost:8001/health/detailed
```

### Query processed events via API

```bash
# All events, paginated
curl "http://localhost:8001/api/data/events?limit=5&offset=0"

# Filter by event type
curl "http://localhost:8001/api/data/events?event_type=login"
```

### View processing statistics

```bash
curl http://localhost:8001/api/data/stats
```

### Query the database directly

```bash
docker exec -it postgres_db psql -U user -d processed_data \
  -c "SELECT message_id, event_type, processed_at FROM processed_events ORDER BY id DESC LIMIT 10;"
```

### Monitor RabbitMQ queues

Open [http://localhost:15672](http://localhost:15672) — login: `guest` / `guest`

---

## Running Tests

### Producer API Tests

```bash
cd producer-api
pip install -r requirements.txt
pytest tests/ -v --cov=src --cov-report=term-missing
```

### Consumer Service Tests

```bash
cd consumer-service
pip install -r requirements.txt
pytest tests/ -v --cov=src --cov-report=term-missing
```

### Running all tests inside Docker

```bash
docker compose run --rm producer_api pytest tests/ -v --cov=src --cov-report=term-missing
docker compose run --rm consumer_service pytest tests/ -v --cov=src --cov-report=term-missing
```

---

## Design Choices

### Idempotency

The Consumer checks `message_id` existence in the database **before** transformation and write. Additionally, the `INSERT` statement uses `ON CONFLICT (message_id) DO NOTHING`, providing a double safety net at the database level. This ensures that even if the same message is delivered multiple times (e.g., after a consumer crash during ack), the result is always identical.

### Retry Logic with Exponential Backoff

Each failed `process_data_message` invocation is retried up to `MAX_RETRIES` times (default: 3). Delay follows `base_delay * 2^(attempt-1)`: 1 s → 2 s → 4 s. This handles transient failures (network blips, DB locks) without hammering the system.

### Dead-Letter Queue (DLQ)

After all retries are exhausted, the original message plus error context is published to `data_ingest_dlq`. The DLQ is a durable RabbitMQ queue, so messages survive broker restarts. The `GET /api/dead-letters` endpoint peeks at the DLQ and requeues messages (nack+requeue=True), preserving them for repeated inspection.

### Structured JSON Logging

Both services emit logs as JSON objects with consistent fields (`timestamp`, `level`, `service`, `logger`, `message`). This is log-aggregator friendly (Elasticsearch, Loki, CloudWatch) and makes correlation via `message_id` trivial.

### Asynchronous I/O

- The **Producer** uses `pika` (synchronous) in a fire-and-forget async wrapper. Pika is a lightweight, battle-tested AMQP library; the per-request connection model avoids shared channel state between concurrent requests.
- The **Consumer** uses `aio-pika`, a fully async AMQP client. Messages are dispatched via `asyncio.ensure_future`, enabling concurrent processing without blocking the event loop. `asyncpg` provides high-throughput async PostgreSQL access.

### Database Schema

```sql
CREATE TABLE processed_events (
    id                BIGSERIAL    PRIMARY KEY,
    message_id        UUID         NOT NULL UNIQUE,
    original_timestamp TIMESTAMPTZ NOT NULL,
    processed_at      TIMESTAMPTZ  NOT NULL,
    event_type        TEXT         NOT NULL,
    processed_data    JSONB        NOT NULL
);
```

The `UNIQUE` constraint on `message_id` enforces idempotency at the DB layer. `JSONB` allows efficient indexing and querying of the processed payload.

---

## Stopping the Services

```bash
docker compose down
```

To remove volumes (database data):

```bash
docker compose down -v
```
