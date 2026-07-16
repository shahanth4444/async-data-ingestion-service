import pytest
import json
from unittest.mock import patch, MagicMock
from uuid import UUID
from datetime import datetime, timezone


@pytest.mark.asyncio
async def test_publish_message_success():
    from src.services.message_publisher import publish_message

    mock_connection = MagicMock()
    mock_channel = MagicMock()
    mock_connection.channel.return_value = mock_channel
    mock_connection.is_closed = False

    with patch("src.services.message_publisher.pika.BlockingConnection", return_value=mock_connection):
        message = {
            "message_id": "test-uuid-1234",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "data": {"user_id": "user1", "event_type": "page_view", "details": {}},
        }
        await publish_message(message)

    mock_channel.queue_declare.assert_called()
    mock_channel.basic_publish.assert_called_once()
    call_kwargs = mock_channel.basic_publish.call_args.kwargs
    assert call_kwargs["routing_key"] == "data_ingest_queue"
    body = json.loads(call_kwargs["body"].decode())
    assert body["message_id"] == "test-uuid-1234"


@pytest.mark.asyncio
async def test_publish_message_body_is_valid_json():
    from src.services.message_publisher import publish_message

    mock_connection = MagicMock()
    mock_channel = MagicMock()
    mock_connection.channel.return_value = mock_channel
    mock_connection.is_closed = False

    message = {
        "message_id": "json-test-uuid",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "data": {"user_id": "u", "event_type": "e", "details": {"nested": {"key": "val"}}},
    }
    with patch("src.services.message_publisher.pika.BlockingConnection", return_value=mock_connection):
        await publish_message(message)

    raw_body = mock_channel.basic_publish.call_args.kwargs["body"]
    parsed = json.loads(raw_body.decode("utf-8"))
    assert parsed["data"]["details"]["nested"]["key"] == "val"


@pytest.mark.asyncio
async def test_publish_uses_persistent_delivery_mode():
    from src.services.message_publisher import publish_message

    mock_connection = MagicMock()
    mock_channel = MagicMock()
    mock_connection.channel.return_value = mock_channel
    mock_connection.is_closed = False

    with patch("src.services.message_publisher.pika.BlockingConnection", return_value=mock_connection):
        await publish_message({"message_id": "x", "timestamp": "t", "data": {}})

    props = mock_channel.basic_publish.call_args.kwargs["properties"]
    assert int(props.delivery_mode) == 2


@pytest.mark.asyncio
async def test_publish_message_connection_error():
    import pika.exceptions
    from src.services.message_publisher import publish_message

    with patch(
        "src.services.message_publisher.pika.BlockingConnection",
        side_effect=pika.exceptions.AMQPConnectionError("refused"),
    ):
        with pytest.raises(pika.exceptions.AMQPConnectionError):
            await publish_message({"message_id": "x", "timestamp": "t", "data": {}})


@pytest.mark.asyncio
async def test_publish_message_closes_connection_on_error():
    from src.services.message_publisher import publish_message

    mock_connection = MagicMock()
    mock_connection.is_closed = False
    mock_channel = MagicMock()
    mock_connection.channel.return_value = mock_channel
    mock_channel.basic_publish.side_effect = Exception("publish error")

    with patch("src.services.message_publisher.pika.BlockingConnection", return_value=mock_connection):
        with pytest.raises(Exception, match="publish error"):
            await publish_message({"message_id": "x", "timestamp": "t", "data": {}})

    mock_connection.close.assert_called_once()


@pytest.mark.asyncio
async def test_publish_does_not_close_already_closed_connection():
    from src.services.message_publisher import publish_message

    mock_connection = MagicMock()
    mock_connection.is_closed = True
    mock_channel = MagicMock()
    mock_connection.channel.return_value = mock_channel
    mock_channel.basic_publish.side_effect = Exception("fail")

    with patch("src.services.message_publisher.pika.BlockingConnection", return_value=mock_connection):
        with pytest.raises(Exception):
            await publish_message({"message_id": "x", "timestamp": "t", "data": {}})

    mock_connection.close.assert_not_called()


@pytest.mark.asyncio
async def test_message_id_is_valid_uuid(monkeypatch):
    from src.routes.ingest import ingest_data
    from src.schemas.data_ingest import DataIngestPayload
    import asyncio

    captured = {}

    async def fake_publish(msg):
        captured["message"] = msg

    monkeypatch.setattr("src.routes.ingest.publish_message", fake_publish)

    payload = DataIngestPayload(user_id="user1", event_type="click", details={"x": 1})
    result = await ingest_data(payload)

    assert result.status == "accepted"
    UUID(result.message_id)
    assert captured["message"]["data"]["user_id"] == "user1"
    assert captured["message"]["data"]["event_type"] == "click"


@pytest.mark.asyncio
async def test_message_timestamp_is_utc_iso(monkeypatch):
    from src.routes.ingest import ingest_data
    from src.schemas.data_ingest import DataIngestPayload

    captured = {}

    async def fake_publish(msg):
        captured["message"] = msg

    monkeypatch.setattr("src.routes.ingest.publish_message", fake_publish)

    payload = DataIngestPayload(user_id="u", event_type="e", details={})
    await ingest_data(payload)

    ts = captured["message"]["timestamp"]
    parsed = datetime.fromisoformat(ts)
    assert parsed.tzinfo is not None


@pytest.mark.asyncio
async def test_message_envelope_contains_all_fields(monkeypatch):
    from src.routes.ingest import ingest_data
    from src.schemas.data_ingest import DataIngestPayload

    captured = {}

    async def fake_publish(msg):
        captured["message"] = msg

    monkeypatch.setattr("src.routes.ingest.publish_message", fake_publish)

    payload = DataIngestPayload(user_id="u1", event_type="view", details={"page": 1})
    await ingest_data(payload)

    msg = captured["message"]
    assert "message_id" in msg
    assert "timestamp" in msg
    assert "data" in msg
    assert msg["data"]["details"] == {"page": 1}


def test_payload_validation_missing_user_id():
    from pydantic import ValidationError
    from src.schemas.data_ingest import DataIngestPayload

    with pytest.raises(ValidationError):
        DataIngestPayload(event_type="click", details={})


def test_payload_validation_missing_event_type():
    from pydantic import ValidationError
    from src.schemas.data_ingest import DataIngestPayload

    with pytest.raises(ValidationError):
        DataIngestPayload(user_id="u1", details={})


def test_payload_validation_blank_user_id():
    from pydantic import ValidationError
    from src.schemas.data_ingest import DataIngestPayload

    with pytest.raises(ValidationError):
        DataIngestPayload(user_id="   ", event_type="click", details={})


def test_payload_validation_blank_event_type():
    from pydantic import ValidationError
    from src.schemas.data_ingest import DataIngestPayload

    with pytest.raises(ValidationError):
        DataIngestPayload(user_id="u1", event_type="  ", details={})


def test_payload_extra_fields_allowed():
    from src.schemas.data_ingest import DataIngestPayload

    p = DataIngestPayload(user_id="u1", event_type="purchase", details={}, extra_field="x")
    assert p.user_id == "u1"


def test_payload_details_defaults_to_empty_dict():
    from src.schemas.data_ingest import DataIngestPayload

    p = DataIngestPayload(user_id="u1", event_type="login", details={})
    assert p.details == {}


def test_payload_details_can_contain_nested_structures():
    from src.schemas.data_ingest import DataIngestPayload

    p = DataIngestPayload(
        user_id="u1",
        event_type="action",
        details={"a": {"b": {"c": [1, 2, 3]}}},
    )
    assert p.details["a"]["b"]["c"] == [1, 2, 3]


def test_payload_user_id_stripped_for_validation():
    from pydantic import ValidationError
    from src.schemas.data_ingest import DataIngestPayload

    with pytest.raises(ValidationError):
        DataIngestPayload(user_id="\t\n", event_type="e", details={})
