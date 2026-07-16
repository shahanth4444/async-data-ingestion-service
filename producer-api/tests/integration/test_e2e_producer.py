import pytest
from unittest.mock import patch
from uuid import UUID
from datetime import datetime
from httpx import AsyncClient, ASGITransport


@pytest.fixture
async def test_client():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest.mark.asyncio
async def test_health_endpoint():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == "producer-api"


@pytest.mark.asyncio
async def test_ingest_valid_payload_returns_202(mock_publish):
    from src.app import app

    with patch("src.routes.ingest.publish_message", new=mock_publish):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/api/data/ingest",
                json={"user_id": "user123", "event_type": "page_view", "details": {"path": "/home"}},
            )

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "accepted"
    assert "message_id" in body
    UUID(body["message_id"])


@pytest.mark.asyncio
async def test_ingest_missing_user_id_returns_422():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/data/ingest",
            json={"event_type": "page_view", "details": {}},
        )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_ingest_missing_event_type_returns_422():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/data/ingest",
            json={"user_id": "u1", "details": {}},
        )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_ingest_blank_user_id_returns_422():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/data/ingest",
            json={"user_id": "   ", "event_type": "click", "details": {}},
        )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_ingest_empty_body_returns_422():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/api/data/ingest", json={})

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_ingest_publisher_failure_returns_500():
    from src.app import app

    async def failing_publish(message: dict) -> None:
        raise Exception("broker down")

    with patch("src.routes.ingest.publish_message", new=failing_publish):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/api/data/ingest",
                json={"user_id": "u1", "event_type": "click", "details": {}},
            )

    assert response.status_code == 500
    assert "broker down" in response.json()["detail"]


@pytest.mark.asyncio
async def test_ingest_message_contains_all_envelope_fields(mock_publish):
    from src.app import app

    captured = {}

    async def capturing_publish(message: dict) -> None:
        captured["message"] = message

    with patch("src.routes.ingest.publish_message", new=capturing_publish):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            await client.post(
                "/api/data/ingest",
                json={"user_id": "abc", "event_type": "login", "details": {"browser": "chrome"}},
            )

    msg = captured["message"]
    UUID(msg["message_id"])
    datetime.fromisoformat(msg["timestamp"])
    assert msg["data"]["user_id"] == "abc"
    assert msg["data"]["event_type"] == "login"
    assert msg["data"]["details"] == {"browser": "chrome"}


@pytest.mark.asyncio
async def test_ingest_with_nested_details(mock_publish):
    from src.app import app

    captured = {}

    async def capturing_publish(message: dict) -> None:
        captured["message"] = message

    with patch("src.routes.ingest.publish_message", new=capturing_publish):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/api/data/ingest",
                json={
                    "user_id": "u1",
                    "event_type": "purchase",
                    "details": {"items": [{"id": 1, "qty": 2}], "total": 99.99},
                },
            )

    assert response.status_code == 202
    assert captured["message"]["data"]["details"]["total"] == 99.99


@pytest.mark.asyncio
async def test_ingest_response_message_id_matches_envelope(mock_publish):
    from src.app import app

    captured = {}

    async def capturing_publish(message: dict) -> None:
        captured["message"] = message

    with patch("src.routes.ingest.publish_message", new=capturing_publish):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post(
                "/api/data/ingest",
                json={"user_id": "u", "event_type": "e", "details": {}},
            )

    assert response.json()["message_id"] == captured["message"]["message_id"]


@pytest.mark.asyncio
async def test_ingest_non_json_body_returns_422():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post(
            "/api/data/ingest",
            content=b"not json at all",
            headers={"Content-Type": "application/json"},
        )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_docs_endpoint_accessible():
    from src.app import app

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/docs")

    assert response.status_code == 200
