import asyncio
import copy
import json
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from mfi_ddb.data_adapters.aconity import AconityDataAdapter
from mfi_ddb.data_adapters.websocket import WebSocketDataAdapter
from mfi_ddb.utils.exceptions import ConfigError


@pytest.mark.parametrize("adapter", [AconityDataAdapter, WebSocketDataAdapter])
def test_example_schema_and_queue_validation(adapter):
    config = copy.deepcopy(adapter.CONFIG_EXAMPLE)
    adapter.SCHEMA.model_validate(config)
    assert adapter.SCHEMA.model_json_schema()["properties"]["topics"]
    config["queue_size"] = 0
    with pytest.raises(ValidationError):
        adapter.SCHEMA.model_validate(config)


def test_first_frame_is_buffered_before_connect_returns():
    def connect(adapter):
        adapter._WebSocket__on_message(None, json.dumps({"topic": "State", "value": "001"}))

    with patch.object(WebSocketDataAdapter, "connect", connect):
        adapter = WebSocketDataAdapter(copy.deepcopy(WebSocketDataAdapter.CONFIG_EXAMPLE))
    adapter.get_data()
    assert adapter.data["machine_state"]["data/value"] == 1


def test_safe_parsing_queue_limit_and_wildcard(tmp_path):
    config = copy.deepcopy(WebSocketDataAdapter.CONFIG_EXAMPLE)
    config["topics"] = [{"component_id": "state", "topic": "State/#"}]
    config["queue_size"] = 1
    with patch.object(WebSocketDataAdapter, "connect"):
        adapter = WebSocketDataAdapter(config)
    marker = tmp_path / "must-not-exist"
    expression = f"__import__('pathlib').Path({str(marker)!r}).touch()"
    for value in ("old", expression):
        adapter._WebSocket__on_message(None, json.dumps({"topic": "State/signal", "value": value}))
    assert not marker.exists()
    assert len(adapter.buffer_data["state"]) == 1
    adapter.get_data()
    assert adapter.data["state"]["signal/value"] == expression
    adapter._WebSocket__on_message(None, "[]")
    adapter._WebSocket__on_message(None, "not JSON")
    assert adapter.buffer_data["state"] == []


def test_aconity_subscribes_and_closes_without_stopping_loop_early():
    client = SimpleNamespace(
        data=SimpleNamespace(
            add_processor=lambda topics, callback: callback(topics[0], {"value": "True"}),
            subscribe_data_topic=AsyncMock(),
            subscribe_event_topic=AsyncMock(),
        ),
        close=AsyncMock(),
    )
    with patch("mfi_ddb.data_adapters.aconity.AconityClient") as factory:
        factory.create = AsyncMock(return_value=client)
        adapter = AconityDataAdapter(copy.deepcopy(AconityDataAdapter.CONFIG_EXAMPLE))
        adapter.get_data()
        assert adapter.data["aconity_state"]["data/value"] is True
        assert client.data.subscribe_data_topic.await_count == 2
        client.data.subscribe_event_topic.assert_awaited_once_with("task")
        adapter.disconnect()
    client.close.assert_awaited_once()
    assert not adapter._thread.is_alive()
    assert adapter._loop.is_closed()


def test_aconity_login_failure_reaches_caller():
    with patch("mfi_ddb.data_adapters.aconity.AconityClient") as factory:
        factory.create = AsyncMock(side_effect=RuntimeError("login rejected"))
        with pytest.raises(ConfigError, match="login rejected"):
            AconityDataAdapter(copy.deepcopy(AconityDataAdapter.CONFIG_EXAMPLE))


def test_aconity_31_cleanup_cancels_vendor_background_tasks():
    closed = threading.Event()

    async def vendor_websocket():
        try:
            await asyncio.sleep(3600)
        finally:
            closed.set()

    async def create(*args, **kwargs):
        asyncio.create_task(vendor_websocket())
        return SimpleNamespace(
            data=SimpleNamespace(
                add_processor=lambda *args: None,
                subscribe_data_topic=AsyncMock(),
                subscribe_event_topic=AsyncMock(),
            )
        )  # The 3.1.0 client has no close() method.

    with patch("mfi_ddb.data_adapters.aconity.AconityClient") as factory:
        factory.create = create
        adapter = AconityDataAdapter(copy.deepcopy(AconityDataAdapter.CONFIG_EXAMPLE))
        adapter.disconnect()
    assert closed.is_set()
    assert not adapter._thread.is_alive()
    assert adapter._loop.is_closed()
