import pytest
import asyncio
from unittest.mock import AsyncMock, MagicMock
from datetime import datetime, timezone


@pytest.fixture(scope="session")
def event_loop_policy():
    return asyncio.DefaultEventLoopPolicy()


@pytest.fixture
def base_message() -> dict:
    return {
        "message_id": "aaaaaaaa-bbbb-cccc-dddd-000000000000",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "data": {
            "user_id": "test_user",
            "event_type": "test_event",
            "details": {"source": "unit_test"},
        },
    }


@pytest.fixture
def mock_channel() -> MagicMock:
    channel = MagicMock()
    channel.default_exchange = AsyncMock()
    return channel


@pytest.fixture
def mock_db_not_exists():
    return AsyncMock(return_value=False)


@pytest.fixture
def mock_db_exists():
    return AsyncMock(return_value=True)


@pytest.fixture
def mock_save():
    return AsyncMock()
