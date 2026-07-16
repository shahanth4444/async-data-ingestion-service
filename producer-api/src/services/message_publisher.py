import json
import pika
import pika.exceptions
from src.config import (
    MESSAGE_QUEUE_HOST,
    MESSAGE_QUEUE_PORT,
    MESSAGE_QUEUE_USER,
    MESSAGE_QUEUE_PASS,
    QUEUE_NAME,
    DLQ_NAME,
)
from src.logger import get_logger

log = get_logger(__name__)


def _get_connection_params() -> pika.ConnectionParameters:
    credentials = pika.PlainCredentials(MESSAGE_QUEUE_USER, MESSAGE_QUEUE_PASS)
    return pika.ConnectionParameters(
        host=MESSAGE_QUEUE_HOST,
        port=MESSAGE_QUEUE_PORT,
        credentials=credentials,
        heartbeat=600,
        blocked_connection_timeout=300,
        connection_attempts=3,
        retry_delay=2,
    )


def _declare_queue(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.queue_declare(queue=DLQ_NAME, durable=True)
    channel.queue_declare(
        queue=QUEUE_NAME,
        durable=True,
        arguments={
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": DLQ_NAME,
        },
    )


async def publish_message(message: dict) -> None:
    connection = None
    try:
        params = _get_connection_params()
        connection = pika.BlockingConnection(params)
        channel = connection.channel()
        _declare_queue(channel)

        body = json.dumps(message, default=str)
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=body.encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
                message_id=message.get("message_id"),
            ),
        )
        log.info(
            "Message published",
            extra={"message_id": message.get("message_id"), "queue": QUEUE_NAME},
        )
    except pika.exceptions.AMQPConnectionError as exc:
        log.error("Failed to connect to RabbitMQ", extra={"error": str(exc)})
        raise
    except Exception as exc:
        log.error("Unexpected error during publish", extra={"error": str(exc)})
        raise
    finally:
        if connection and not connection.is_closed:
            connection.close()
