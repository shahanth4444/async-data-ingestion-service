import asyncio
import json
import aio_pika
from datetime import datetime, timezone
from typing import Callable, Awaitable

from src.config import MAX_RETRIES, RETRY_BASE_DELAY, DLQ_NAME
from src.logger import get_logger

log = get_logger(__name__)


async def publish_to_dlq(
    channel: aio_pika.Channel,
    message: dict,
    error: str,
    attempt_count: int = 0,
) -> None:
    dlq_payload = {
        "original_message": message,
        "error": error,
        "attempts": attempt_count,
        "dlq_timestamp": datetime.now(timezone.utc).isoformat(),
    }
    try:
        await channel.default_exchange.publish(
            aio_pika.Message(
                body=json.dumps(dlq_payload, default=str).encode("utf-8"),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                content_type="application/json",
            ),
            routing_key=DLQ_NAME,
        )
        log.warning(
            "Message sent to DLQ",
            extra={
                "message_id": message.get("message_id"),
                "dlq": DLQ_NAME,
                "attempts": attempt_count,
                "error": error,
            },
        )
    except Exception as dlq_exc:
        log.error(
            "CRITICAL: Failed to publish message to DLQ",
            extra={
                "message_id": message.get("message_id"),
                "dlq_error": str(dlq_exc),
                "original_error": error,
            },
        )
        raise


async def execute_with_retry(
    handler: Callable[[dict], Awaitable[None]],
    message: dict,
    channel: aio_pika.Channel,
    max_retries: int = MAX_RETRIES,
    base_delay: float = RETRY_BASE_DELAY,
) -> None:
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            await handler(message)
            if attempt > 1:
                log.info(
                    "Processing succeeded after retry",
                    extra={"message_id": message.get("message_id"), "successful_attempt": attempt},
                )
            return
        except Exception as exc:
            last_exc = exc
            delay = base_delay * (2 ** (attempt - 1))
            log.warning(
                "Processing attempt failed",
                extra={
                    "message_id": message.get("message_id"),
                    "attempt": attempt,
                    "max_retries": max_retries,
                    "retry_delay_seconds": delay,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                },
            )
            if attempt < max_retries:
                await asyncio.sleep(delay)

    log.error(
        "All retry attempts exhausted, routing to DLQ",
        extra={"message_id": message.get("message_id"), "error": str(last_exc)},
    )
    await publish_to_dlq(channel, message, str(last_exc), attempt_count=max_retries)
