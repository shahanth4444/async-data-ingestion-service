import asyncio
import json
import aio_pika
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse
from contextlib import asynccontextmanager

from src.config import (
    MESSAGE_QUEUE_HOST,
    MESSAGE_QUEUE_PORT,
    MESSAGE_QUEUE_USER,
    MESSAGE_QUEUE_PASS,
    DLQ_NAME,
    CONSUMER_API_HOST,
    CONSUMER_API_PORT,
    LOG_LEVEL,
)
from src.services.message_consumer import start_consuming
from src.services.db_repository import get_pool, close_pool, get_processed_events, get_stats
from src.logger import get_logger

log = get_logger(__name__, LOG_LEVEL)

_consumer_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _consumer_task
    await get_pool()
    _consumer_task = asyncio.create_task(start_consuming())
    log.info("Consumer task started")
    yield
    if _consumer_task and not _consumer_task.done():
        _consumer_task.cancel()
        try:
            await asyncio.wait_for(_consumer_task, timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
    await close_pool()
    log.info("Consumer task stopped and pool closed")


app = FastAPI(
    title="Consumer Service",
    description="Async message consumer — processes RabbitMQ events, stores to PostgreSQL, exposes DLQ and event APIs.",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)


@app.get("/health", tags=["Health"], summary="Shallow health check")
async def health_check() -> dict:
    return {"status": "ok", "service": "consumer-service"}


@app.get("/health/detailed", tags=["Health"], summary="Deep health check (DB + MQ reachability)")
async def health_check_detailed() -> JSONResponse:
    status = {"service": "consumer-service", "db": "unknown", "rabbitmq": "unknown"}
    http_status = 200

    try:
        pool = await get_pool()
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        status["db"] = "ok"
    except Exception as exc:
        status["db"] = f"error: {exc}"
        http_status = 503

    try:
        url = (
            f"amqp://{MESSAGE_QUEUE_USER}:{MESSAGE_QUEUE_PASS}"
            f"@{MESSAGE_QUEUE_HOST}:{MESSAGE_QUEUE_PORT}/"
        )
        conn = await asyncio.wait_for(aio_pika.connect_robust(url), timeout=3.0)
        await conn.close()
        status["rabbitmq"] = "ok"
    except Exception as exc:
        status["rabbitmq"] = f"error: {exc}"
        http_status = 503

    status["overall"] = "ok" if http_status == 200 else "degraded"
    return JSONResponse(status_code=http_status, content=status)


@app.get("/api/dead-letters", tags=["DLQ"], summary="Retrieve messages from the Dead-Letter Queue")
async def get_dead_letters(limit: int = Query(default=20, ge=1, le=100)) -> JSONResponse:
    url = (
        f"amqp://{MESSAGE_QUEUE_USER}:{MESSAGE_QUEUE_PASS}"
        f"@{MESSAGE_QUEUE_HOST}:{MESSAGE_QUEUE_PORT}/"
    )
    messages: list[dict] = []
    try:
        connection = await aio_pika.connect_robust(url)
        async with connection:
            channel = await connection.channel()
            dlq = await channel.declare_queue(DLQ_NAME, durable=True, passive=True)
            for _ in range(limit):
                incoming = await dlq.get(no_ack=False, fail=False)
                if incoming is None:
                    break
                try:
                    body = json.loads(incoming.body.decode("utf-8"))
                except Exception:
                    body = {"raw": incoming.body.decode("utf-8", errors="replace")}
                messages.append(body)
                await incoming.nack(requeue=True)
    except Exception as exc:
        log.error("Failed to retrieve DLQ messages", extra={"error": str(exc)})
        return JSONResponse(
            status_code=503,
            content={"detail": f"Could not retrieve DLQ messages: {exc}"},
        )

    return JSONResponse(status_code=200, content={"count": len(messages), "messages": messages})


@app.get(
    "/api/data/events",
    tags=["Events"],
    summary="Query processed events stored in the database",
)
async def list_processed_events(
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    event_type: str | None = Query(default=None, description="Filter by event type"),
) -> JSONResponse:
    try:
        events = await get_processed_events(limit=limit, offset=offset, event_type=event_type)
        return JSONResponse(
            status_code=200,
            content={"count": len(events), "offset": offset, "events": events},
        )
    except Exception as exc:
        log.error("Failed to retrieve processed events", extra={"error": str(exc)})
        return JSONResponse(status_code=503, content={"detail": f"Database error: {exc}"})


@app.get(
    "/api/data/stats",
    tags=["Events"],
    summary="Get processing statistics (total count, breakdown by event type)",
)
async def processing_stats() -> JSONResponse:
    try:
        stats = await get_stats()
        return JSONResponse(status_code=200, content=stats)
    except Exception as exc:
        log.error("Failed to retrieve stats", extra={"error": str(exc)})
        return JSONResponse(status_code=503, content={"detail": f"Database error: {exc}"})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("src.app:app", host=CONSUMER_API_HOST, port=CONSUMER_API_PORT, reload=False)
