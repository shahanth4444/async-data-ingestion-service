import pytest
import json
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime, timezone
from httpx import AsyncClient, ASGITransport


def make_message(message_id: str = "aaaaaaaa-bbbb-cccc-dddd-000000000001") -> dict:
    return {
        "message_id": message_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "data": {"user_id": "test_user", "event_type": "test_event", "details": {}},
    }


@pytest.mark.asyncio
async def test_retry_success_on_first_attempt(mock_channel):
    from src.utils.retry_logic import execute_with_retry

    handler = AsyncMock()
    msg = make_message()
    await execute_with_retry(handler, msg, mock_channel, max_retries=3, base_delay=0.0)
    handler.assert_awaited_once_with(msg)


@pytest.mark.asyncio
async def test_retry_succeeds_on_second_attempt(mock_channel):
    from src.utils.retry_logic import execute_with_retry

    call_count = 0

    async def flaky_handler(msg):
        nonlocal call_count
        call_count += 1
        if call_count < 2:
            raise RuntimeError("transient error")

    with patch("src.utils.retry_logic.asyncio.sleep", new=AsyncMock()):
        await execute_with_retry(flaky_handler, make_message(), mock_channel, max_retries=3, base_delay=0.0)

    assert call_count == 2


@pytest.mark.asyncio
async def test_retry_sends_to_dlq_after_exhaustion(mock_channel):
    from src.utils.retry_logic import execute_with_retry

    async def always_fails(msg):
        raise RuntimeError("permanent error")

    with (
        patch("src.utils.retry_logic.asyncio.sleep", new=AsyncMock()),
        patch("src.utils.retry_logic.publish_to_dlq", new=AsyncMock()) as mock_dlq,
    ):
        await execute_with_retry(always_fails, make_message(), mock_channel, max_retries=3, base_delay=0.0)
        mock_dlq.assert_awaited_once()
        call_args = mock_dlq.call_args
        assert "permanent error" in call_args.args[2]


@pytest.mark.asyncio
@pytest.mark.parametrize("max_retries", [1, 2, 3, 5])
async def test_retry_exact_attempt_count(max_retries, mock_channel):
    from src.utils.retry_logic import execute_with_retry

    attempts = []

    async def counting_handler(msg):
        attempts.append(1)
        raise RuntimeError("fail")

    with (
        patch("src.utils.retry_logic.asyncio.sleep", new=AsyncMock()),
        patch("src.utils.retry_logic.publish_to_dlq", new=AsyncMock()),
    ):
        await execute_with_retry(
            counting_handler, make_message(), mock_channel, max_retries=max_retries, base_delay=0.0
        )

    assert len(attempts) == max_retries


@pytest.mark.asyncio
async def test_retry_dlq_payload_contains_original_message(mock_channel):
    from src.utils.retry_logic import execute_with_retry

    async def always_fails(msg):
        raise RuntimeError("db error")

    message = make_message("aaaaaaaa-bbbb-cccc-dddd-999999999999")
    captured_dlq = {}

    async def fake_dlq(channel, msg, error, attempt_count=0):
        captured_dlq["message"] = msg
        captured_dlq["error"] = error
        captured_dlq["attempts"] = attempt_count

    with (
        patch("src.utils.retry_logic.asyncio.sleep", new=AsyncMock()),
        patch("src.utils.retry_logic.publish_to_dlq", new=fake_dlq),
    ):
        await execute_with_retry(always_fails, message, mock_channel, max_retries=3, base_delay=0.0)

    assert captured_dlq["message"]["message_id"] == message["message_id"]
    assert "db error" in captured_dlq["error"]
    assert captured_dlq["attempts"] == 3


@pytest.mark.asyncio
async def test_exponential_backoff_delays(mock_channel):
    from src.utils.retry_logic import execute_with_retry

    sleep_calls = []

    async def record_sleep(delay):
        sleep_calls.append(delay)

    async def always_fails(msg):
        raise RuntimeError("fail")

    with (
        patch("src.utils.retry_logic.asyncio.sleep", new=record_sleep),
        patch("src.utils.retry_logic.publish_to_dlq", new=AsyncMock()),
    ):
        await execute_with_retry(always_fails, make_message(), mock_channel, max_retries=3, base_delay=1.0)

    assert len(sleep_calls) == 2
    assert sleep_calls[0] == 1.0
    assert sleep_calls[1] == 2.0


@pytest.mark.asyncio
async def test_publish_to_dlq_includes_attempt_count(mock_channel):
    from src.utils.retry_logic import publish_to_dlq

    mock_channel.default_exchange.publish = AsyncMock()

    await publish_to_dlq(mock_channel, make_message(), "some error", attempt_count=3)

    mock_channel.default_exchange.publish.assert_awaited_once()
    call_args = mock_channel.default_exchange.publish.call_args
    published_body = json.loads(call_args.args[0].body.decode())
    assert published_body["attempts"] == 3
    assert published_body["error"] == "some error"
    assert "dlq_timestamp" in published_body
    assert "original_message" in published_body


@pytest.mark.asyncio
async def test_health_endpoint():
    from src.app import app

    with (
        patch("src.app.get_pool", new=AsyncMock()),
        patch("src.app.close_pool", new=AsyncMock()),
        patch("src.app.start_consuming", new=AsyncMock()),
        patch("asyncio.create_task", return_value=MagicMock(done=MagicMock(return_value=False))),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == "consumer-service"


@pytest.mark.asyncio
async def test_dead_letters_endpoint_returns_503_on_mq_failure():
    from src.app import app

    with (
        patch("src.app.get_pool", new=AsyncMock()),
        patch("src.app.close_pool", new=AsyncMock()),
        patch("src.app.start_consuming", new=AsyncMock()),
        patch("asyncio.create_task", return_value=MagicMock(done=MagicMock(return_value=False))),
        patch("src.app.aio_pika.connect_robust", side_effect=Exception("MQ down")),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/api/dead-letters")

    assert response.status_code == 503
    assert "MQ down" in response.json()["detail"]


@pytest.mark.asyncio
async def test_events_endpoint_returns_data():
    from src.app import app

    mock_events = [
        {
            "id": 1,
            "message_id": "aaaaaaaa-0000-0000-0000-000000000001",
            "original_timestamp": "2024-01-01T00:00:00+00:00",
            "processed_at": "2024-01-01T00:00:01+00:00",
            "event_type": "login",
            "processed_data": {"user_id": "ALICE"},
        }
    ]

    with (
        patch("src.app.get_pool", new=AsyncMock()),
        patch("src.app.close_pool", new=AsyncMock()),
        patch("src.app.start_consuming", new=AsyncMock()),
        patch("asyncio.create_task", return_value=MagicMock(done=MagicMock(return_value=False))),
        patch("src.app.get_processed_events", new=AsyncMock(return_value=mock_events)),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/api/data/events?limit=10")

    assert response.status_code == 200
    body = response.json()
    assert body["count"] == 1
    assert body["events"][0]["event_type"] == "login"


@pytest.mark.asyncio
async def test_stats_endpoint_returns_breakdown():
    from src.app import app

    mock_stats = {
        "total_processed": 42,
        "by_event_type": [{"event_type": "login", "count": 30}, {"event_type": "logout", "count": 12}],
    }

    with (
        patch("src.app.get_pool", new=AsyncMock()),
        patch("src.app.close_pool", new=AsyncMock()),
        patch("src.app.start_consuming", new=AsyncMock()),
        patch("asyncio.create_task", return_value=MagicMock(done=MagicMock(return_value=False))),
        patch("src.app.get_stats", new=AsyncMock(return_value=mock_stats)),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.get("/api/data/stats")

    assert response.status_code == 200
    body = response.json()
    assert body["total_processed"] == 42
    assert len(body["by_event_type"]) == 2
