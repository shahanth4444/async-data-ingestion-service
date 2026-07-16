from datetime import datetime, timezone
from src.services.db_repository import message_id_exists, save_processed_data
from src.logger import get_logger

log = get_logger(__name__)


async def process_data_message(message: dict) -> None:
    message_id: str = message["message_id"]
    log.info("Processing message", extra={"message_id": message_id})

    if await message_id_exists(message_id):
        log.warning(
            "Duplicate message detected, skipping",
            extra={"message_id": message_id},
        )
        return

    data: dict = message["data"].copy()
    processed_at = datetime.now(timezone.utc).isoformat()
    data["processed_at"] = processed_at

    if "user_id" in data and isinstance(data["user_id"], str):
        data["user_id"] = data["user_id"].upper()

    await save_processed_data(
        message_id=message_id,
        original_timestamp=message["timestamp"],
        processed_at=processed_at,
        event_type=message["data"].get("event_type", "unknown"),
        processed_data=data,
    )
    log.info("Message processed and saved", extra={"message_id": message_id})
