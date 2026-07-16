import pytest
import asyncio


@pytest.fixture(scope="session")
def event_loop_policy():
    return asyncio.DefaultEventLoopPolicy()


@pytest.fixture
def mock_publish():
    async def _noop(message: dict) -> None:
        pass
    return _noop


@pytest.fixture
def valid_payload() -> dict:
    return {
        "user_id": "test_user_001",
        "event_type": "page_view",
        "details": {"path": "/home", "duration_ms": 1200},
    }


@pytest.fixture
def minimal_payload() -> dict:
    return {"user_id": "u", "event_type": "e", "details": {}}
