import json
import asyncpg
from src.config import DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_NAME
from src.logger import get_logger

log = get_logger(__name__)

_pool: asyncpg.Pool | None = None

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS processed_events (
    id                  BIGSERIAL    PRIMARY KEY,
    message_id          UUID         NOT NULL UNIQUE,
    original_timestamp  TIMESTAMPTZ  NOT NULL,
    processed_at        TIMESTAMPTZ  NOT NULL,
    event_type          TEXT         NOT NULL,
    processed_data      JSONB        NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_processed_events_event_type
    ON processed_events (event_type);

CREATE INDEX IF NOT EXISTS idx_processed_events_processed_at
    ON processed_events (processed_at DESC);

CREATE INDEX IF NOT EXISTS idx_processed_events_original_ts
    ON processed_events (original_timestamp DESC);
"""


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        dsn = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        _pool = await asyncpg.create_pool(dsn=dsn, min_size=2, max_size=10)
        async with _pool.acquire() as conn:
            await conn.execute(CREATE_TABLE_SQL)
        log.info("Database pool created and schema ensured")
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool:
        await _pool.close()
        _pool = None
        log.info("Database pool closed")


async def message_id_exists(message_id: str) -> bool:
    pool = await get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT 1 FROM processed_events WHERE message_id = $1::uuid",
            message_id,
        )
        return row is not None


async def save_processed_data(
    message_id: str,
    original_timestamp: str,
    processed_at: str,
    event_type: str,
    processed_data: dict,
) -> None:
    from datetime import datetime

    if isinstance(original_timestamp, str):
        original_timestamp = datetime.fromisoformat(original_timestamp)
    if isinstance(processed_at, str):
        processed_at = datetime.fromisoformat(processed_at)

    pool = await get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            result = await conn.execute(
                """
                INSERT INTO processed_events
                    (message_id, original_timestamp, processed_at, event_type, processed_data)
                VALUES
                    ($1::uuid, $2::timestamptz, $3::timestamptz, $4, $5::jsonb)
                ON CONFLICT (message_id) DO NOTHING
                """,
                message_id,
                original_timestamp,
                processed_at,
                event_type,
                json.dumps(processed_data),
            )
    log.info(
        "Processed event saved",
        extra={"message_id": message_id, "result": result},
    )


async def get_processed_events(
    limit: int = 20,
    offset: int = 0,
    event_type: str | None = None,
) -> list[dict]:
    pool = await get_pool()
    query = "SELECT * FROM processed_events"
    args: list = []
    if event_type:
        query += " WHERE event_type = $1"
        args.append(event_type)
    query += " ORDER BY processed_at DESC"
    args.append(limit)
    query += f" LIMIT ${len(args)}"
    args.append(offset)
    query += f" OFFSET ${len(args)}"
    async with pool.acquire() as conn:
        rows = await conn.fetch(query, *args)
    return [
        {
            "id": r["id"],
            "message_id": str(r["message_id"]),
            "original_timestamp": r["original_timestamp"].isoformat(),
            "processed_at": r["processed_at"].isoformat(),
            "event_type": r["event_type"],
            "processed_data": (
                json.loads(r["processed_data"])
                if isinstance(r["processed_data"], str)
                else dict(r["processed_data"])
            ),
        }
        for r in rows
    ]


async def get_stats() -> dict:
    pool = await get_pool()
    async with pool.acquire() as conn:
        total = await conn.fetchval("SELECT COUNT(*) FROM processed_events")
        by_type = await conn.fetch(
            "SELECT event_type, COUNT(*) as count FROM processed_events GROUP BY event_type ORDER BY count DESC"
        )
    return {
        "total_processed": total,
        "by_event_type": [{"event_type": r["event_type"], "count": r["count"]} for r in by_type],
    }
