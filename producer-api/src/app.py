from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from src.routes.ingest import router as ingest_router
from src.config import LOG_LEVEL, MESSAGE_QUEUE_HOST, MESSAGE_QUEUE_PORT, MESSAGE_QUEUE_USER, MESSAGE_QUEUE_PASS
from src.logger import get_logger

log = get_logger(__name__, LOG_LEVEL)

app = FastAPI(
    title="Producer API",
    description="Asynchronous data ingestion service — validates payloads and publishes events to RabbitMQ.",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)


@app.exception_handler(ValidationError)
async def validation_exception_handler(request: Request, exc: ValidationError) -> JSONResponse:
    log.warning("Validation error on request", extra={"errors": exc.errors()})
    return JSONResponse(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, content={"detail": exc.errors()})


@app.get("/health", tags=["Health"], summary="Shallow health check")
async def health_check() -> dict:
    return {"status": "ok", "service": "producer-api"}


@app.get("/health/detailed", tags=["Health"], summary="Deep health check — verifies RabbitMQ connectivity")
async def health_check_detailed() -> JSONResponse:
    import pika
    import pika.exceptions

    result: dict = {"service": "producer-api", "rabbitmq": "unknown"}
    http_status = 200
    try:
        credentials = pika.PlainCredentials(MESSAGE_QUEUE_USER, MESSAGE_QUEUE_PASS)
        params = pika.ConnectionParameters(
            host=MESSAGE_QUEUE_HOST,
            port=MESSAGE_QUEUE_PORT,
            credentials=credentials,
            connection_attempts=1,
            socket_timeout=3,
        )
        conn = pika.BlockingConnection(params)
        conn.close()
        result["rabbitmq"] = "ok"
    except Exception as exc:
        result["rabbitmq"] = f"error: {exc}"
        http_status = 503

    result["overall"] = "ok" if http_status == 200 else "degraded"
    return JSONResponse(status_code=http_status, content=result)


app.include_router(ingest_router, prefix="/api")


if __name__ == "__main__":
    import uvicorn
    from src.config import APP_HOST, APP_PORT

    uvicorn.run("src.app:app", host=APP_HOST, port=APP_PORT, reload=False)
