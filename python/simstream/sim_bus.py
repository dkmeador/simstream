"""
sim_bus.py

SimBus is the top-level orchestrator.  It:

  - Accepts sim connection configs (sim_id, pub endpoint, pull endpoint)
  - Creates and starts ReceiverThread instances (one per sim)
  - Creates and starts a shared SenderThread
  - Creates and starts the asyncio MessageRouter, GarbageCollector, LogManager
  - Exposes SimController and TableStore for user code
  - Provides register_check() for declarative or imperative check registration
  - Handles clean shutdown

Typical usage
-------------

    import asyncio
    from simstream import SimBus, SimConfig
    from simstream.log_manager import LogFormat

    async def main():
        bus = SimBus(
            sims=[
                SimConfig("dut",    pub="tcp://localhost:5555", pull="tcp://localhost:5560"),
                SimConfig("bmodel", pub="tcp://localhost:5556", pull="tcp://localhost:5561"),
            ],
            log_format=LogFormat.PARQUET,
            log_dir="sim_logs",
            retention_window_ns=5_000_000,  # 5 ms
        )
        bus.register_check(MyLatencyCheck)

        async with bus:
            # bus.controller and bus.table_store are available here
            await asyncio.sleep(3600)  # run until simulation ends

    asyncio.run(main())
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any

from .check_runner import CheckRunner
from .garbage_collector import GarbageCollector
from .log_manager import LogFormat, LogManager
from .message_router import MessageRouter
from .messages import ScalarMessage
from .receiver_thread import ReceiverThread
from .sender_thread import SenderThread
from .sim_check import SimCheck
from .sim_controller import SimController
from .table_store import TableStore
from .waiter_registry import WaiterRegistry

logger = logging.getLogger(__name__)


@dataclass
class SimConfig:
    """Connection parameters for one simulator."""
    sim_id: str
    pub: str    # ZMQ endpoint to subscribe to (SV publishes here)
    pull: str   # ZMQ endpoint to push to (SV pulls from here)


class SimBus:
    """
    Top-level orchestrator for the SimStream system.

    Parameters
    ----------
    sims : list[SimConfig]
        One entry per simulator.
    log_format : LogFormat
        Parquet, CSV, or NONE.
    log_dir : str
        Directory for log files.
    log_flush_batch : int
        Number of rows to buffer before flushing to disk.
    log_flush_interval_s : float
        Periodic flush interval in seconds.
    retention_window_ns : float
        How many nanoseconds of row history to keep in memory.
    gc_interval_s : float
        How often the GarbageCollector runs its eviction sweep.
    inbound_queue_size : int
        Max depth of the inbound message queue.
    outbound_queue_size : int
        Max depth of the outbound message queue.
    scalar_queue_size : int
        Max depth of the scalar message queue exposed to user code.
    """

    def __init__(
        self,
        sims: list[SimConfig],
        log_format: LogFormat = LogFormat.PARQUET,
        log_dir: str = "sim_logs",
        log_flush_batch: int = 1000,
        log_flush_interval_s: float = 5.0,
        retention_window_ns: float = 1_000_000.0,
        gc_interval_s: float = 0.1,
        inbound_queue_size: int = 10_000,
        outbound_queue_size: int = 1_000,
        scalar_queue_size: int = 1_000,
    ) -> None:
        self._sim_configs = {cfg.sim_id: cfg for cfg in sims}

        # Queues
        self._inbound_queue: asyncio.Queue = asyncio.Queue(maxsize=inbound_queue_size)
        self._outbound_queue: asyncio.Queue = asyncio.Queue(maxsize=outbound_queue_size)
        self._scalar_queue: asyncio.Queue[ScalarMessage] = asyncio.Queue(
            maxsize=scalar_queue_size
        )

        # Core data layer
        self._table_store = TableStore()
        self._waiter_registry = WaiterRegistry()

        # Log manager
        self._log_manager = LogManager(
            output_dir=log_dir,
            fmt=log_format,
            flush_batch_size=log_flush_batch,
            flush_interval_s=log_flush_interval_s,
        )

        # Check infrastructure
        self._check_runner = CheckRunner(
            table_store=self._table_store,
            waiter_registry=self._waiter_registry,
            outbound_queue=self._outbound_queue,
            connected_sim_ids_fn=self._connected_sim_ids,
        )

        # Message router
        self._message_router = MessageRouter(
            inbound_queue=self._inbound_queue,
            table_store=self._table_store,
            waiter_registry=self._waiter_registry,
            log_manager=self._log_manager,
            check_runner=self._check_runner,
            scalar_queue=self._scalar_queue,
        )

        # Garbage collector
        self._gc = GarbageCollector(
            table_store=self._table_store,
            waiter_registry=self._waiter_registry,
            retention_window_ns=retention_window_ns,
            interval_s=gc_interval_s,
        )

        # Background threads (created in start())
        self._receiver_threads: list[ReceiverThread] = []
        self._sender_thread: SenderThread | None = None

        # Public interfaces
        self._controller: SimController | None = None

        # Track whether we've been started
        self._started = False

    # ------------------------------------------------------------------
    # Public API: registration
    # ------------------------------------------------------------------

    def register_check(self, check: "type[SimCheck] | SimCheck") -> None:
        """
        Register a SimCheck class or instance.

        Can be called before or after start().
        """
        self._check_runner.register(check)

    # ------------------------------------------------------------------
    # Public API: accessors
    # ------------------------------------------------------------------

    @property
    def table_store(self) -> TableStore:
        """Direct access to the TableStore for post-sim analysis or notebooks."""
        return self._table_store

    @property
    def controller(self) -> SimController:
        """Send severity messages and scalars back to simulators."""
        if self._controller is None:
            raise RuntimeError("SimBus not started — call start() or use 'async with'")
        return self._controller

    async def scalars(self) -> "AsyncIterator[ScalarMessage]":
        """
        Async generator that yields incoming ScalarMessages.

        Usage::
            async for scalar in bus.scalars():
                print(scalar.name, scalar.value)
        """
        while True:
            msg = await self._scalar_queue.get()
            yield msg

    def _connected_sim_ids(self) -> list[str]:
        return list(self._sim_configs.keys())

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start all background threads and asyncio tasks."""
        if self._started:
            return

        loop = asyncio.get_running_loop()

        # Build the controller
        self._controller = SimController(
            outbound_queue=self._outbound_queue,
            connected_sim_ids_fn=self._connected_sim_ids,
        )

        # Sender thread (one shared, connects to all sims)
        sender_endpoints = {cfg.sim_id: cfg.pull for cfg in self._sim_configs.values()}
        self._sender_thread = SenderThread(
            sim_endpoints=sender_endpoints,
            loop=loop,
        )
        self._sender_thread.set_async_queue(self._outbound_queue)
        self._sender_thread.start()

        # Receiver threads (one per sim)
        for cfg in self._sim_configs.values():
            rt = ReceiverThread(
                sim_id=cfg.sim_id,
                endpoint=cfg.pub,
                queue=self._inbound_queue,
                loop=loop,
            )
            rt.start()
            self._receiver_threads.append(rt)

        # Asyncio tasks
        self._log_manager.start()
        self._message_router.start()
        self._gc.start()

        self._started = True
        logger.info("SimBus started with sims: %s", list(self._sim_configs.keys()))

    async def stop(self) -> None:
        """Gracefully shut down all components."""
        if not self._started:
            return

        logger.info("SimBus shutting down...")

        # Stop asyncio tasks first
        await self._check_runner.stop()
        await self._message_router.stop()
        await self._gc.stop()

        # Cancel pending waiters so suspended checks can exit
        self._waiter_registry.cancel_all()

        # Flush and close log files
        self._log_manager.flush_all()
        await self._log_manager.close()

        # Stop background threads
        for rt in self._receiver_threads:
            rt.stop()
        for rt in self._receiver_threads:
            rt.join(timeout=2.0)
        self._receiver_threads.clear()

        if self._sender_thread is not None:
            # Signal sender via the async queue sentinel
            await self._outbound_queue.put(None)  # type: ignore[arg-type]
            self._sender_thread.stop()
            self._sender_thread.join(timeout=2.0)
            self._sender_thread = None

        self._started = False
        logger.info("SimBus stopped")

    # ------------------------------------------------------------------
    # Async context manager
    # ------------------------------------------------------------------

    async def __aenter__(self) -> "SimBus":
        await self.start()
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.stop()
