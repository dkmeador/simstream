"""
message_router.py

MessageRouter is an asyncio task that drains the shared inbound queue and
routes each message to all downstream consumers:

  SchemaMessage   → TableStore.register_schema()
                  → LogManager.register_schema()

  TableRowMessage → TableStore.append()         (per row)
                  → LogManager.write()           (per row)
                  → WaiterRegistry.notify()      (per row, after store)
                  → CheckRunner.notify_row()     (per row)

  ScalarMessage   → ScalarStore (future) or direct dispatch

The router runs as a single asyncio Task so all downstream calls are
serialized within the event loop — no locking needed in TableStore,
WaiterRegistry, or CheckRunner.
"""

from __future__ import annotations

import asyncio
import logging

from .check_runner import CheckRunner
from .log_manager import LogManager
from .messages import (
    AnyOutboundMessage,
    SchemaMessage,
    ScalarMessage,
    TableRowMessage,
    deserialize_outbound,
)
from .table_store import TableStore
from .waiter_registry import WaiterRegistry

logger = logging.getLogger(__name__)


class MessageRouter:
    """
    Drains (sim_id, raw_dict) tuples from the inbound queue and dispatches
    each message to the appropriate consumers.

    Parameters
    ----------
    inbound_queue : asyncio.Queue
        Fed by ReceiverThread instances.  Items are (sim_id, raw_dict).
    table_store : TableStore
    waiter_registry : WaiterRegistry
    log_manager : LogManager
    check_runner : CheckRunner
    scalar_queue : asyncio.Queue | None
        Optional queue where ScalarMessages are placed for user consumption.
        If None, scalar messages are only logged.
    """

    def __init__(
        self,
        inbound_queue: "asyncio.Queue[tuple[str, dict]]",
        table_store: TableStore,
        waiter_registry: WaiterRegistry,
        log_manager: LogManager,
        check_runner: CheckRunner,
        scalar_queue: "asyncio.Queue[ScalarMessage] | None" = None,
    ) -> None:
        self._inbound_queue = inbound_queue
        self._table_store = table_store
        self._waiter_registry = waiter_registry
        self._log_manager = log_manager
        self._check_runner = check_runner
        self._scalar_queue = scalar_queue
        self._task: asyncio.Task | None = None
        self._messages_processed: int = 0

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.create_task(self._run(), name="MessageRouter")

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.debug("MessageRouter stopped (processed %d messages)",
                     self._messages_processed)

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    async def _run(self) -> None:
        logger.debug("MessageRouter started")
        try:
            while True:
                sim_id, raw = await self._inbound_queue.get()
                try:
                    self._dispatch(sim_id, raw)
                except Exception as exc:
                    logger.error("MessageRouter dispatch error for sim '%s': %s", sim_id, exc)
                finally:
                    self._inbound_queue.task_done()
                    self._messages_processed += 1
        except asyncio.CancelledError:
            raise

    # ------------------------------------------------------------------
    # Dispatch
    # ------------------------------------------------------------------

    def _dispatch(self, sim_id: str, raw: dict) -> None:
        """Deserialize and route a single raw dict."""
        try:
            msg = deserialize_outbound(raw)
        except KeyError as exc:
            logger.warning("MessageRouter: unknown message type from sim '%s': %s", sim_id, exc)
            return

        # Override sim_id from the message itself if present and non-empty;
        # otherwise use the sim_id from the ReceiverThread (connection level).
        # The message-level sim_id takes precedence so a sim can self-identify.
        effective_sim_id = getattr(msg, "sim_id", None) or sim_id

        if isinstance(msg, SchemaMessage):
            self._handle_schema(effective_sim_id, msg)
        elif isinstance(msg, TableRowMessage):
            self._handle_table_row(effective_sim_id, msg)
        elif isinstance(msg, ScalarMessage):
            self._handle_scalar(effective_sim_id, msg)
        else:
            logger.warning("MessageRouter: unhandled message type %s", type(msg).__name__)

    def _handle_schema(self, sim_id: str, msg: SchemaMessage) -> None:
        msg.sim_id = sim_id
        self._table_store.register_schema(msg)
        self._log_manager.register_schema(msg)
        logger.debug("Schema registered: %s.%s (%d columns)",
                     sim_id, msg.table_name, len(msg.columns))

    def _handle_table_row(self, sim_id: str, msg: TableRowMessage) -> None:
        # Resolve table_id → table_name
        resolved = self._table_store.resolve_table_id(sim_id, msg.table_id)
        if resolved is None:
            logger.warning(
                "MessageRouter: row for unknown table_id=%d from sim '%s' — "
                "schema not yet received", msg.table_id, sim_id
            )
            return
        _, table_name = resolved

        for row in msg.rows:
            # Append to store
            try:
                self._table_store.append(sim_id, table_name, row)
            except (KeyError, ValueError) as exc:
                logger.warning("TableStore append error: %s", exc)
                continue

            # Log to file
            self._log_manager.write(sim_id, table_name, row)

            # Resolve waiters before firing checks so that a check which
            # immediately re-waits on the same table is handled correctly.
            ts = float(row.get("timestamp", 0.0))
            self._waiter_registry.notify(sim_id, table_name, ts)

            # Fire checks
            self._check_runner.notify_row(sim_id, table_name, row)

    def _handle_scalar(self, sim_id: str, msg: ScalarMessage) -> None:
        msg.sim_id = sim_id
        logger.debug("Scalar received: %s.%s = %r @ %.1f ns",
                     sim_id, msg.name, msg.value, msg.timestamp_ns)
        if self._scalar_queue is not None:
            try:
                self._scalar_queue.put_nowait(msg)
            except asyncio.QueueFull:
                logger.warning("MessageRouter: scalar_queue full, dropping scalar '%s'",
                               msg.name)

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def messages_processed(self) -> int:
        return self._messages_processed
