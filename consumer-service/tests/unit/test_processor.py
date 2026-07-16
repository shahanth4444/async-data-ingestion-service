import pytest
from unittest.mock import AsyncMock, patch
from datetime import datetime, timezone


@pytest.mark.asyncio
async def test_process_data_message_success(base_message, mock_db_not_exists, mock_save):
    from src.services.data_processor import process_data_message

    with (
        patch("src.services.data_processor.message_id_exists", new=mock_db_not_exists),
        patch("src.services.data_processor.save_processed_data", new=mock_save),
    ):
        await process_data_message(base_message)

    mock_save.assert_awaited_once()
    call_kwargs = mock_save.call_args.kwargs
    assert call_kwargs["message_id"] == base_message["message_id"]
    assert call_kwargs["processed_data"]["user_id"] == "TEST_USER"
    assert "processed_at" in call_kwargs["processed_data"]


@pytest.mark.asyncio
async def test_process_data_message_duplicate_skip(base_message, mock_db_exists, mock_save):
    from src.services.data_processor import process_data_message

    with (
        patch("src.services.data_processor.message_id_exists", new=mock_db_exists),
        patch("src.services.data_processor.save_processed_data", new=mock_save),
    ):
        await process_data_message(base_message)

    mock_save.assert_not_awaited()


@pytest.mark.asyncio
async def test_user_id_normalized_to_uppercase(base_message):
    from src.services.data_processor import process_data_message

    saved_data = {}

    async def capture(**kwargs):
        saved_data.update(kwargs)

    base_message["data"]["user_id"] = "lowercase_user"

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch("src.services.data_processor.save_processed_data", new=AsyncMock(side_effect=capture)),
    ):
        await process_data_message(base_message)

    assert saved_data["processed_data"]["user_id"] == "LOWERCASE_USER"


@pytest.mark.asyncio
async def test_processed_at_is_valid_iso_timestamp(base_message):
    from src.services.data_processor import process_data_message

    saved_data = {}

    async def capture(**kwargs):
        saved_data.update(kwargs)

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch("src.services.data_processor.save_processed_data", new=AsyncMock(side_effect=capture)),
    ):
        await process_data_message(base_message)

    assert "processed_at" in saved_data["processed_data"]
    parsed = datetime.fromisoformat(saved_data["processed_data"]["processed_at"])
    assert parsed.tzinfo is not None


@pytest.mark.asyncio
async def test_event_type_passed_to_save(base_message):
    from src.services.data_processor import process_data_message

    saved_data = {}

    async def capture(**kwargs):
        saved_data.update(kwargs)

    base_message["data"]["event_type"] = "checkout"

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch("src.services.data_processor.save_processed_data", new=AsyncMock(side_effect=capture)),
    ):
        await process_data_message(base_message)

    assert saved_data["event_type"] == "checkout"


@pytest.mark.asyncio
async def test_original_data_not_mutated(base_message):
    from src.services.data_processor import process_data_message

    original_user_id = base_message["data"]["user_id"]

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch("src.services.data_processor.save_processed_data", new=AsyncMock()),
    ):
        await process_data_message(base_message)

    assert base_message["data"]["user_id"] == original_user_id


@pytest.mark.asyncio
async def test_original_timestamp_forwarded_to_save(base_message):
    from src.services.data_processor import process_data_message

    saved_data = {}

    async def capture(**kwargs):
        saved_data.update(kwargs)

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch("src.services.data_processor.save_processed_data", new=AsyncMock(side_effect=capture)),
    ):
        await process_data_message(base_message)

    assert saved_data["original_timestamp"] == base_message["timestamp"]


@pytest.mark.asyncio
async def test_missing_event_type_defaults_to_unknown():
    from src.services.data_processor import process_data_message

    saved_data = {}

    async def capture(**kwargs):
        saved_data.update(kwargs)

    message = {
        "message_id": "aaaaaaaa-bbbb-cccc-dddd-555555555555",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "data": {"user_id": "u1", "details": {}},
    }

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch("src.services.data_processor.save_processed_data", new=AsyncMock(side_effect=capture)),
    ):
        await process_data_message(message)

    assert saved_data["event_type"] == "unknown"


@pytest.mark.asyncio
async def test_save_raises_propagates_exception(base_message):
    from src.services.data_processor import process_data_message

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch(
            "src.services.data_processor.save_processed_data",
            new=AsyncMock(side_effect=RuntimeError("DB connection lost")),
        ),
    ):
        with pytest.raises(RuntimeError, match="DB connection lost"):
            await process_data_message(base_message)


@pytest.mark.asyncio
async def test_numeric_user_id_not_transformed():
    from src.services.data_processor import process_data_message

    saved_data = {}

    async def capture(**kwargs):
        saved_data.update(kwargs)

    message = {
        "message_id": "aaaaaaaa-bbbb-cccc-dddd-666666666666",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "data": {"user_id": 12345, "event_type": "scan", "details": {}},
    }

    with (
        patch("src.services.data_processor.message_id_exists", new=AsyncMock(return_value=False)),
        patch("src.services.data_processor.save_processed_data", new=AsyncMock(side_effect=capture)),
    ):
        await process_data_message(message)

    assert saved_data["processed_data"]["user_id"] == 12345
