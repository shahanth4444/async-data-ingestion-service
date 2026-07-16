from fastapi import APIRouter, HTTPException, status
from uuid import uuid4
from datetime import datetime, timezone

from src.schemas.data_ingest import DataIngestPayload, IngestResponse
from src.services.message_publisher import publish_message
from src.logger import get_logger

router = APIRouter()
log = get_logger(__name__)


@router.post(
    "/data/ingest",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=IngestResponse,
    summary="Ingest data event",
    description="Validates the payload and publishes it asynchronously to the message queue.",
)
async def ingest_data(payload: DataIngestPayload) -> IngestResponse:
    message_id = str(uuid4())
    message = {
        "message_id": message_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "data": payload.model_dump(),
    }
    log.info("Received ingest request", extra={"message_id": message_id, "event_type": payload.event_type})
    try:
        await publish_message(message)
    except Exception as exc:
        log.error("Failed to publish message", extra={"message_id": message_id, "error": str(exc)})
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to publish message: {exc}",
        )
    return IngestResponse(status="accepted", message_id=message_id)
