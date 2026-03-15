"""
sender_thread.py

Background thread that owns ZMQ PUSH sockets — one per connected simulator —
and drains an asyncio.Queue of outbound messages to send.

Items on the queue are tuples: (sim_id, message_dict).
The thread serializes message_dict with msgpack and sends it over the
PUSH socket bound to that sim_id.

One SenderThread is shared across all simulators.
"""

from __future__ import annotations

import asyncio
import logging
import queue
import threading
from typing import Any

import msgpack
import zmq

logger = logging.getLogger(__name__)

# Sentinel to shut down the sender thread
_STOP = object()


class SenderThread(threading.Thread):
    """
    Drains outbound messages and sends them over per-sim ZMQ PUSH sockets.

    Parameters
    ----------
    sim_endpoints : dict[str, str]
        Mapping of sim_id → ZMQ PUSH endpoint, e.g.
        {"dut": "tcp://localhost:5560", "bmodel": "tcp://localhost:5561"}.
    loop : asyncio.AbstractEventLoop
        The running event loop; used to bridge the asyncio queue to the
        thread-local sync queue.
    poll_timeout_ms : int
        How long to block on the sync queue before checking for stop.
    """

    def __init__(
        self,
        sim_endpoints: dict[str, str],
        loop: asyncio.AbstractEventLoop,
        poll_timeout_ms: int = 100,
    ) -> None:
        super().__init__(name="SenderThread", daemon=True)
        self._sim_endpoints = dict(sim_endpoints)
        self._loop = loop
        self._poll_timeout_ms = poll_timeout_ms / 1000.0  # convert to seconds for queue.get
        self._sync_queue: queue.Queue = queue.Queue()
        self._stop_event = threading.Event()
        self._context: zmq.Context | None = None

        # asyncio.Queue is set by SimBus before starting the thread
        self._async_queue: "asyncio.Queue[tuple[str, dict] | None] | None" = None

    def set_async_queue(
        self, q: "asyncio.Queue[tuple[str, dict] | None]"
    ) -> None:
        """
        Register the asyncio.Queue that user code and CheckRunner place
        outbound messages on.  Must be called before start().
        """
        self._async_queue = q
        # Start an asyncio task that bridges async queue → sync queue
        asyncio.run_coroutine_threadsafe(self._bridge(), self._loop)

    async def _bridge(self) -> None:
        """
        Async coroutine running in the event loop.
        Moves items from the asyncio queue to the thread-safe sync queue.
        """
        assert self._async_queue is not None
        try:
            while True:
                item = await self._async_queue.get()
                if item is None:
                    self._sync_queue.put(_STOP)
                    return
                self._sync_queue.put(item)
        except asyncio.CancelledError:
            self._sync_queue.put(_STOP)
            raise

    def run(self) -> None:
        self._context = zmq.Context()
        sockets: dict[str, zmq.Socket] = {}
        for sim_id, endpoint in self._sim_endpoints.items():
            sock = self._context.socket(zmq.PUSH)
            sock.connect(endpoint)
            sockets[sim_id] = sock
            logger.info("SenderThread: PUSH connected to %s (%s)", endpoint, sim_id)

        try:
            while not self._stop_event.is_set():
                try:
                    item = self._sync_queue.get(timeout=self._poll_timeout_ms)
                except queue.Empty:
                    continue

                if item is _STOP:
                    break

                sim_id, msg_dict = item
                sock = sockets.get(sim_id)
                if sock is None:
                    logger.warning("SenderThread: no socket for sim_id '%s'", sim_id)
                    continue
                try:
                    payload = msgpack.packb(msg_dict, use_bin_type=True)
                    sock.send(payload, zmq.NOBLOCK)
                except zmq.Again:
                    logger.warning("SenderThread: send buffer full for sim '%s', dropping message",
                                   sim_id)
                except Exception as exc:
                    logger.error("SenderThread: send error for sim '%s': %s", sim_id, exc)
        finally:
            for sock in sockets.values():
                sock.close()
            self._context.term()
            logger.info("SenderThread: stopped")

    def stop(self) -> None:
        """Signal the thread to stop after draining the queue."""
        self._stop_event.set()
        self._sync_queue.put(_STOP)

    def add_sim(self, sim_id: str, endpoint: str) -> None:
        """
        Dynamically add a new sim endpoint.
        Note: this must be called before run() since sockets are created
        in the thread.  Post-start dynamic addition is not supported.
        """
        self._sim_endpoints[sim_id] = endpoint
