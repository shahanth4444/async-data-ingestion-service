# API Documentation

## Producer API — `http://localhost:8000`

Interactive Swagger UI: [http://localhost:8000/docs](http://localhost:8000/docs)
ReDoc: [http://localhost:8000/redoc](http://localhost:8000/redoc)

---

### `GET /health`

Shallow health check. Returns instantly without touching external services.

**Response 200:**
```json
{
  "status": "ok",
  "service": "producer-api"
}
```

---

### `GET /health/detailed`

Deep health check — attempts a real connection to RabbitMQ.

**Response 200 (all healthy):**
```json
{
  "service": "producer-api",
  "rabbitmq": "ok",
  "overall": "ok"
}
```

**Response 503 (degraded):**
```json
{
  "service": "producer-api",
  "rabbitmq": "error: [Errno 111] Connection refused",
  "overall": "degraded"
}
```

---

### `POST /api/data/ingest`

Validate the payload and publish it as a durable event to RabbitMQ. Returns immediately with `202 Accepted` — processing happens asynchronously by the Consumer Service.

**Request Headers:**
```
Content-Type: application/json
```

**Request Body Schema:**

| Field | Type | Required | Description |
|---|---|---|---|
| `user_id` | `string` | ✅ | Non-blank user identifier |
| `event_type` | `string` | ✅ | Non-blank event category |
| `details` | `object` | ✅ | Arbitrary key-value event metadata |
| `*` | `any` | ❌ | Additional fields are allowed (passthrough) |

**Example Request:**
```bash
curl -X POST http://localhost:8000/api/data/ingest \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user_123",
    "event_type": "page_view",
    "details": {
      "path": "/dashboard",
      "duration_ms": 1450,
      "referrer": "https://google.com"
    }
  }'
```

**Response 202 Accepted:**
```json
{
  "status": "accepted",
  "message_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

**Response 422 Unprocessable Entity** (validation failure):
```json
{
  "detail": [
    {
      "type": "missing",
      "loc": ["body", "user_id"],
      "msg": "Field required"
    }
  ]
}
```

**Response 500 Internal Server Error** (RabbitMQ unreachable):
```json
{
  "detail": "Failed to publish message: [Errno 111] Connection refused"
}
```

**Published Message Envelope (internal — what goes into RabbitMQ):**
```json
{
  "message_id": "550e8400-e29b-41d4-a716-446655440000",
  "timestamp": "2024-01-01T12:00:00.000000+00:00",
  "data": {
    "user_id": "user_123",
    "event_type": "page_view",
    "details": { "path": "/dashboard" }
  }
}
```

---

## Consumer Service — `http://localhost:8001`

Interactive Swagger UI: [http://localhost:8001/docs](http://localhost:8001/docs)
ReDoc: [http://localhost:8001/redoc](http://localhost:8001/redoc)

---

### `GET /health`

Shallow health check.

**Response 200:**
```json
{
  "status": "ok",
  "service": "consumer-service"
}
```

---

### `GET /health/detailed`

Deep health check — pings PostgreSQL and RabbitMQ.

**Response 200:**
```json
{
  "service": "consumer-service",
  "db": "ok",
  "rabbitmq": "ok",
  "overall": "ok"
}
```

**Response 503:**
```json
{
  "service": "consumer-service",
  "db": "error: could not connect to server",
  "rabbitmq": "ok",
  "overall": "degraded"
}
```

---

### `GET /api/dead-letters`

Peek at messages in the Dead-Letter Queue. Messages are read with `nack + requeue=True` so they remain in the DLQ after retrieval — this is non-destructive inspection.

**Query Parameters:**

| Param | Type | Default | Description |
|---|---|---|---|
| `limit` | `integer` | `20` | Max messages to retrieve (1–100) |

**Example:**
```bash
curl "http://localhost:8001/api/dead-letters?limit=5"
```

**Response 200:**
```json
{
  "count": 1,
  "messages": [
    {
      "original_message": {
        "message_id": "550e8400-e29b-41d4-a716-446655440000",
        "timestamp": "2024-01-01T12:00:00+00:00",
        "data": { "user_id": "BAD_USER", "event_type": "crash", "details": {} }
      },
      "error": "asyncpg.exceptions.UniqueViolationError: duplicate key",
      "attempts": 3,
      "dlq_timestamp": "2024-01-01T12:00:07.123456+00:00"
    }
  ]
}
```

**Response 503** (RabbitMQ unreachable):
```json
{
  "detail": "Could not retrieve DLQ messages: [Errno 111] Connection refused"
}
```

---

### `GET /api/data/events`

Query processed events persisted in PostgreSQL, with optional filtering and pagination.

**Query Parameters:**

| Param | Type | Default | Description |
|---|---|---|---|
| `limit` | `integer` | `20` | Max records to return (1–200) |
| `offset` | `integer` | `0` | Pagination offset |
| `event_type` | `string` | `null` | Optional filter by event_type |

**Example:**
```bash
curl "http://localhost:8001/api/data/events?limit=10&event_type=page_view"
```

**Response 200:**
```json
{
  "count": 2,
  "offset": 0,
  "events": [
    {
      "id": 5,
      "message_id": "550e8400-e29b-41d4-a716-446655440000",
      "original_timestamp": "2024-01-01T12:00:00+00:00",
      "processed_at": "2024-01-01T12:00:01.123456+00:00",
      "event_type": "page_view",
      "processed_data": {
        "user_id": "USER_123",
        "event_type": "page_view",
        "details": { "path": "/dashboard" },
        "processed_at": "2024-01-01T12:00:01.123456+00:00"
      }
    }
  ]
}
```

---

### `GET /api/data/stats`

Get aggregate processing statistics.

**Example:**
```bash
curl http://localhost:8001/api/data/stats
```

**Response 200:**
```json
{
  "total_processed": 1024,
  "by_event_type": [
    { "event_type": "page_view", "count": 650 },
    { "event_type": "login",     "count": 250 },
    { "event_type": "purchase",  "count": 124 }
  ]
}
```

---

## Message Queue Topology

```
Producer API ──PUBLISH──► [data_ingest_queue] (durable, x-dead-letter-routing-key=data_ingest_dlq)
                                    │
                           Consumer Service
                           (prefetch=10, retry 3x)
                                    │ on exhaustion
                                    ▼
                           [data_ingest_dlq] (durable)
                                    │
                           GET /api/dead-letters (peek, non-destructive)
```

## Database Schema

```sql
CREATE TABLE processed_events (
    id                  BIGSERIAL    PRIMARY KEY,
    message_id          UUID         NOT NULL UNIQUE,
    original_timestamp  TIMESTAMPTZ  NOT NULL,
    processed_at        TIMESTAMPTZ  NOT NULL,
    event_type          TEXT         NOT NULL,
    processed_data      JSONB        NOT NULL
);

CREATE INDEX idx_processed_events_event_type   ON processed_events (event_type);
CREATE INDEX idx_processed_events_processed_at ON processed_events (processed_at DESC);
CREATE INDEX idx_processed_events_original_ts  ON processed_events (original_timestamp DESC);
```

### Useful Queries

```sql
-- View last 10 processed events
SELECT message_id, event_type, processed_at
FROM processed_events
ORDER BY processed_at DESC
LIMIT 10;

-- Count by event type
SELECT event_type, COUNT(*) FROM processed_events GROUP BY event_type;

-- Check for a specific message
SELECT * FROM processed_events WHERE message_id = '550e8400-e29b-41d4-a716-446655440000';
```
