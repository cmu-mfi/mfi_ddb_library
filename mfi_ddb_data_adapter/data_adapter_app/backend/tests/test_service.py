"""Service deployment checks without devices, a broker or native adapter wheels."""

import asyncio
import importlib
import sys
import threading
import types
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def backend(monkeypatch, tmp_path):
    # Device/native dependencies are outside these lifecycle tests. The real
    # router, persistence layer, ASGI apps and recovery worker are exercised.
    monkeypatch.chdir(tmp_path)
    monkeypatch.setitem(sys.modules, "mfi_ddb", types.ModuleType("mfi_ddb"))
    existing_modules = set(sys.modules)
    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            monkeypatch.delitem(sys.modules, name)
    router = importlib.import_module("app.api.v0.router")
    recovery = importlib.import_module("app.services.connection_recovery")
    store = importlib.import_module("app.services.connection_store")
    service = importlib.import_module("app.service")
    monkeypatch.setattr(router, "DB_PATH", tmp_path / "connections.db")
    monkeypatch.delenv("MFI_DAA_RESUME_CONNECTIONS", raising=False)
    monkeypatch.setattr(
        router, "connection_recovery", recovery.ConnectionRecovery(0.01)
    )
    yield types.SimpleNamespace(
        router=router, recovery=recovery, store=store, service=service
    )
    for name in set(sys.modules) - existing_modules:
        if name == "app" or name.startswith("app."):
            del sys.modules[name]


def save(backend, conn_id="saved", desired="streaming"):
    backend.store.init_db(backend.router.DB_PATH)
    backend.store.save_connection(
        conn_id,
        "Local Files",
        {"watch_dir": ["C:/Lab Data"]},
        {"mqtt": {"broker_address": "remote-broker", "broker_port": 1883}},
        True,
        1,
        desired,
        backend.router.DB_PATH,
    )


class FakeConnection:
    def __init__(self, **config):
        self.__dict__.update(config)
        self.is_connected = False
        self.is_streaming = False
        self.disconnects = 0

    def connect_and_stream(self):
        self.is_connected = self.is_streaming = True

    def disconnect(self):
        self.disconnects += 1
        self.is_connected = self.is_streaming = False


async def until(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(0.005)


def test_service_serves_ui_api_and_runs_backend_lifespan(
    backend, tmp_path, monkeypatch
):
    save(backend, desired="stopped")
    monkeypatch.setattr(backend.router, "AdapterFactory", FakeConnection)
    build = tmp_path / "built UI"
    build.mkdir()
    (build / "index.html").write_text("<html>Data Adapter App</html>")
    (build / "app.js").write_text("console.log('app')")
    with TestClient(backend.service.create_app(build)) as client:
        assert client.get("/").text == "<html>Data Adapter App</html>"
        assert client.get("/app.js").status_code == 200
        assert client.get("/api/connections/health").json()["active_connections"] == 1
        assert client.get("/api/connections/all").json()[0]["id"] == "saved"
        assert client.get("/api/docs").status_code == 200
        assert client.get("/api/missing").status_code == 404
        assert client.get("/%2e%2e/connections.db").status_code == 404
    assert not backend.router.active_connections


def test_service_requires_built_ui(backend, tmp_path):
    with pytest.raises(RuntimeError, match="Frontend build is missing"):
        backend.service.create_app(tmp_path)


def test_default_startup_still_requires_manual_reconnect(backend, monkeypatch):
    save(backend)
    monkeypatch.setattr(backend.router, "AdapterFactory", FakeConnection)

    async def scenario():
        async with backend.router.lifespan(None):
            assert not backend.router.active_connections["saved"].is_connected
            assert not backend.router.connection_recovery.pending
            assert (
                backend.store.load_all_connections(backend.router.DB_PATH)[0][
                    "desired_state"
                ]
                == "stopped"
            )

    asyncio.run(scenario())


def test_service_retries_remote_outage_and_preserves_state_on_shutdown(
    backend, monkeypatch
):
    save(backend)
    save(backend, "paused", "paused")
    save(backend, "stopped", "stopped")
    monkeypatch.setenv("MFI_DAA_RESUME_CONNECTIONS", "1")
    monkeypatch.setattr(backend.router, "AdapterFactory", FakeConnection)
    attempts = []

    def connect(connection):
        attempts.append(connection)
        if len(attempts) == 1:
            raise OSError("network not ready")
        connection.connect_and_stream()

    monkeypatch.setattr(backend.recovery, "connect_when_broker_ready", connect)

    async def scenario():
        async with backend.router.lifespan(None):
            # Startup returns before waiting for the remote broker.
            assert not attempts
            connection = backend.router.active_connections["saved"]
            await until(lambda: connection.is_streaming)
            assert len(attempts) == 2
            assert not backend.router.active_connections["paused"].is_connected
            assert not backend.router.active_connections["stopped"].is_connected
        assert connection.disconnects == 1
        states = {
            row["conn_id"]: row["desired_state"]
            for row in backend.store.load_all_connections(backend.router.DB_PATH)
        }
        assert states == {
            "saved": "streaming",
            "paused": "stopped",
            "stopped": "stopped",
        }

    asyncio.run(scenario())


@pytest.mark.parametrize("operation", ["stop", "delete"])
def test_manual_control_waits_for_inflight_recovery(backend, monkeypatch, operation):
    save(backend)
    monkeypatch.setenv("MFI_DAA_RESUME_CONNECTIONS", "1")
    monkeypatch.setattr(backend.router, "AdapterFactory", FakeConnection)
    entered, release = threading.Event(), threading.Event()

    def connect(connection):
        entered.set()
        assert release.wait(3)
        connection.connect_and_stream()

    monkeypatch.setattr(backend.recovery, "connect_when_broker_ready", connect)

    async def scenario():
        async with backend.router.lifespan(None):
            await until(entered.is_set)
            connection = backend.router.active_connections["saved"]
            endpoint = getattr(backend.router, f"connection_{operation}")
            request = asyncio.create_task(endpoint("saved"))
            await asyncio.sleep(0.02)
            assert not request.done()
            release.set()
            await request
            assert not connection.is_connected
            assert "saved" not in backend.router.connection_recovery.pending
        rows = backend.store.load_all_connections(backend.router.DB_PATH)
        assert (
            not rows if operation == "delete" else rows[0]["desired_state"] == "stopped"
        )

    asyncio.run(scenario())


def test_stop_interrupts_retry_delay(backend, monkeypatch):
    save(backend)
    monkeypatch.setenv("MFI_DAA_RESUME_CONNECTIONS", "1")
    monkeypatch.setattr(backend.router, "AdapterFactory", FakeConnection)
    monkeypatch.setattr(backend.router.connection_recovery, "retry_seconds", 3600)
    attempt = threading.Event()

    def offline(_connection):
        attempt.set()
        raise OSError("broker offline")

    monkeypatch.setattr(backend.recovery, "connect_when_broker_ready", offline)

    async def scenario():
        async with backend.router.lifespan(None):
            await until(attempt.is_set)
            await asyncio.wait_for(backend.router.connection_stop("saved"), timeout=1)
            assert not backend.router.connection_recovery.pending

    asyncio.run(scenario())


def test_broker_preflight_does_not_create_adapter_during_outage(backend, monkeypatch):
    connection = FakeConnection(streamer_cfg={"mqtt": {"broker_address": "broker"}})
    connection.connect_and_stream = Mock()
    monkeypatch.setattr(
        backend.recovery.socket,
        "create_connection",
        Mock(side_effect=OSError("offline")),
    )
    with pytest.raises(OSError):
        backend.recovery.connect_when_broker_ready(connection)
    connection.connect_and_stream.assert_not_called()


def test_failed_streamer_setup_cleans_up_adapter(backend):
    factory = importlib.import_module("app.services.adapter_factory").AdapterFactory
    connection = object.__new__(factory)
    adapter = Mock()
    connection.validate_configs = lambda: True
    connection.adp_class = Mock(return_value=adapter)
    connection.adp_cfg = {}
    connection.streamer_cfg = {}
    connection.is_polling = False
    connection.streamer_class = Mock(side_effect=OSError("broker disconnected"))
    with pytest.raises(OSError):
        connection.connect_and_stream()
    adapter.disconnect.assert_called_once()


def test_saved_watch_directory_preflight_preserves_database(backend, tmp_path):
    preflight = importlib.import_module("app.services.service_preflight")
    watch = tmp_path / "Lab files & data"
    watch.mkdir()
    save(backend)
    with backend.store._connect(backend.router.DB_PATH) as connection:
        connection.execute(
            "UPDATE connections SET adapter_cfg = ?",
            ('{"watch_dir": ["Lab files & data"]}',),
        )
    before = backend.router.DB_PATH.read_bytes()
    assert preflight.local_files_directories(
        str(backend.router.DB_PATH), str(tmp_path)
    ) == [str(watch)]
    assert backend.router.DB_PATH.read_bytes() == before
    assert (
        preflight.local_files_directories(str(tmp_path / "new.db"), str(tmp_path)) == []
    )
    watch.rmdir()
    with pytest.raises(ValueError, match="does not exist"):
        preflight.local_files_directories(str(backend.router.DB_PATH), str(tmp_path))
