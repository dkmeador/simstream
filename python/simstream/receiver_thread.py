"""
receiver_thread.py

Background thread that owns a ZMQ SUB socket for one simulator.
Receives msgpack-encoded messages, decodes them to dicts, and places
them on an asyncio.Queue for the MessageRouter to consume.

One ReceiverThread is created per connected sim_id.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any

import msgpack
import zmq

logger = logging.getLogger(__name__)


class ReceiverThread(threading.Thread):
    """
    Subscribes to a ZMQ PUB socket for one simulator and feeds decoded
    message dicts into an asyncio.Queue.

    Parameters
    ----------
    sim_id : str
        Identifier for this simulator (used for logging and message tagging).
    endpoint : str
        ZMQ endpoint to connect to, e.g. "tcp://localhost:5555".
    queue : asyncio.Queue
        Shared queue where decoded message dicts are placed.
        Items are tuples: (sim_id, raw_dict).
    loop : asyncio.AbstractEventLoop
        The running event loop; required for thread-safe queue puts.
    topics : list[str] | None
        ZMQ subscription topics (as bytes).  Pass None to subscribe to all.
    poll_timeout_ms : int
        ZMQ poll timeout in milliseconds; controls how quickly the thread
        responds to a stop signal.
    """

    def __init__(
        self,
        sim_id: str,
        endpoint: str,
        queue: "asyncio.Queue[tuple[str, dict]]",
        loop: asyncio.AbstractEventLoop,
        topics: list[bytes] | None = None,
        poll_timeout_ms: int = 100,
    ) -> None:
        super().__init__(name=f"ReceiverThread-{sim_id}", daemon=True)
        self._sim_id = sim_id
        self._endpoint = endpoint
        self._queue = queue
        self._loop = loop
        self._topics = topics  # None → subscribe to all ("")
        self._poll_timeout_ms = poll_timeout_ms
        self._stop_event = threading.Event()
        self._context: zmq.Context | None = None

    def run(self) -> None:
        self._context = zmq.Context()
        socket: zmq.Socket = self._context.socket(zmq.SUB)
        socket.connect(self._endpoint)

        if self._topics:
            for topic in self._topics:
                socket.setsockopt(zmq.SUBSCRIBE, topic)
        else:
            socket.setsockopt(zmq.SUBSCRIBE, b"")  # subscribe to all

        poller = zmq.Poller()
        poller.register(socket, zmq.POLLIN)

        logger.info("ReceiverThread[%s]: connected to %s", self._sim_id, self._endpoint)

        try:
            while not self._stop_event.is_set():
                events = poller.poll(self._poll_timeout_ms)
                if not events:
                    continue
                # ZMQ PUB/SUB: first frame is topic, second is payload
                frames = socket.recv_multipart()
                if len(frames) < 2:
                    logger.warning("ReceiverThread[%s]: malformed message (< 2 frames)",
                                   self._sim_id)
                    continue
                payload = frames[-1]  # last frame is always the msgpack payload
                try:
                    raw: dict = msgpack.unpackb(payload, raw=False)
                except Exception as exc:
                    logger.warning("ReceiverThread[%s]: msgpack decode error: %s",
                                   self._sim_id, exc)
                    continue

                # Thread-safe put into the asyncio queue
                asyncio.run_coroutine_threadsafe(
                    self._queue.put((self._sim_id, raw)),
                    self._loop,
                )
        finally:
            socket.close()
            self._context.term()
            logger.info("ReceiverThread[%s]: stopped", self._sim_id)

    def stop(self) -> None:
        """Signal the thread to stop.  Returns immediately; join() to wait."""
        self._stop_event.set()
