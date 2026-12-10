"""Retry saved streaming connections without blocking API startup."""

import asyncio
import logging
import socket

from starlette.concurrency import run_in_threadpool

logger = logging.getLogger(__name__)


def connect_when_broker_ready(connection):
    # Local Files starts directory observers in its constructor. Avoid creating
    # them repeatedly while the remote broker/network is still unavailable.
    mqtt = connection.streamer_cfg.get("mqtt", {})
    with socket.create_connection(
        (mqtt["broker_address"], int(mqtt.get("broker_port", 1883))), timeout=5
    ):
        pass
    connection.connect_and_stream()


class ConnectionRecovery:
    def __init__(self, retry_seconds=30):
        self.retry_seconds = retry_seconds
        self.pending = {}

    def start(self, conn_id, connection):
        stop = asyncio.Event()
        task = asyncio.create_task(self._restore(conn_id, connection, stop))
        self.pending[conn_id] = (stop, task)

    async def _restore(self, conn_id, connection, stop):
        while not stop.is_set():
            try:
                await run_in_threadpool(connect_when_broker_ready, connection)
                logger.info("Resumed saved streaming connection conn_id=%s", conn_id)
                return
            except Exception:
                logger.exception(
                    "Could not resume conn_id=%s; retrying in %s seconds",
                    conn_id,
                    self.retry_seconds,
                )
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.retry_seconds)
            except TimeoutError:
                pass

    async def stop(self, conn_id):
        pending = self.pending.get(conn_id)
        if pending is not None:
            stop, task = pending
            stop.set()
            # Do not cancel a running thread: it could finish connecting after a
            # manual Stop/Delete and silently start streaming again.
            await task
            self.pending.pop(conn_id, None)

    async def shutdown(self):
        for stop, _task in self.pending.values():
            stop.set()
        await asyncio.gather(*(task for _stop, task in self.pending.values()))
        self.pending.clear()
