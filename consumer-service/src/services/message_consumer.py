import asyncio
import json
import aio_pika
from aio_pika.abc import AbstractIncomingMessage
from src.config import (
    MESSAGE_QUEUE_HOST,
    MESSAGE_QUEUE_PORT,
    MESSAGE_QUEUE_USER,
    MESSAGE_QUEUE_PASS,
    QUEUE_NAME,
    DLQ_NAME,
)
from src.services.data_processor import process_data_message
from src.utils.retry_logic import execute_with_retry, publish_to_dlq
from src.logger import get_logger

log = get_logger(__name__)


async def _on_message(message: AbstractIncomingMessage, channel: aio_pika.Channel) -> None:
    async with message.process(requeue=False, ignore_processed=True):
        raw_body = message.body
        try:
            body = json.loads(raw_body.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            log.error(
                "Failed to deserialize message body — routing to DLQ",
                extra={"error": str(exc), "raw_bytes": len(raw_body)},
            )
            poison = {
                "message_id": message.message_id or "unknown",
                "raw_body": raw_body.decode("utf-8", errors="replace"),
            }
            await publish_to_dlq(channel, poison, f"Deserialization error: {exc}")
            return

        message_id = body.get("message_id", "unknown")
        log.info("Message received", extra={"message_id": message_id, "queue": QUEUE_NAME})

        await execute_with_retry(
            handler=process_data_message,
            message=body,
            channel=channel,
        )


async def start_consuming() -> None:
    url = (
        f"amqp://{MESSAGE_QUEUE_USER}:{MESSAGE_QUEUE_PASS}"
        f"@{MESSAGE_QUEUE_HOST}:{MESSAGE_QUEUE_PORT}/"
    )
    log.info("Connecting to RabbitMQ", extra={"host": MESSAGE_QUEUE_HOST})

    while True:
        try:
            connection = await aio_pika.connect_robust(url, heartbeat=600)
            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=10)

                await channel.declare_queue(DLQ_NAME, durable=True)
                queue = await channel.declare_queue(
                    QUEUE_NAME,
                    durable=True,
                    arguments={
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": DLQ_NAME,
                    },
                )

                log.info("Consumer ready, waiting for messages", extra={"queue": QUEUE_NAME})

                async with queue.iterator() as queue_iter:
                    async for raw_message in queue_iter:
                        asyncio.ensure_future(_on_message(raw_message, channel))

        except aio_pika.exceptions.AMQPConnectionError as exc:
            log.error("RabbitMQ connection error, retrying in 5s", extra={"error": str(exc)})
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            log.info("Consumer task cancelled gracefully")
            return
        except Exception as exc:
            log.error("Unexpected consumer error, retrying in 5s", extra={"error": str(exc)})
            await asyncio.sleep(5)
