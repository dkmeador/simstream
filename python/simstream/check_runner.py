"""
check_runner.py

CheckRunner maintains a registry of SimCheck classes and fires them as
asyncio Tasks when a triggering row arrives.

Registration
------------
Checks can be registered two ways:

  1. Declaratively — subclass SimCheck with triggers_on set; pass the class
     to register().  CheckRunner instantiates one instance per registration.
  2. Imperatively — call register(check_instance) with an already-constructed
     object.

Firing
------
When MessageRouter calls notify_row(sim_id, table_name, row), CheckRunner
looks up all checks triggered by "sim_id.table_name" and creates an asyncio
Task for each one.  Tasks are tracked so they can be cancelled on shutdown.

Each Task creates a fresh CheckContext scoped to that specific invocation.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from .check_context import CheckContext
from .messages import InboundSeverityMessage
from .sim_check import SimCheck
from .table_store import TableStore
from .waiter_registry import WaiterRegistry

logger = logging.getLogger(__name__)


class CheckRunner:
    """
    Manages the lifecycle of SimCheck instances and their run() Tasks.

    Parameters
    ----------
    table_store : TableStore
    waiter_registry : WaiterRegistry
    outbound_queue : asyncio.Queue
        Shared with SenderThread; severity messages are placed here.
    connected_sim_ids_fn : callable
        Zero-argument callable that returns the current list of connected
        sim_ids.  Called at task creation time so it reflects the current
        connection state.
    """

    def __init__(
        self,
        table_store: TableStore,
        waiter_registry: WaiterRegistry,
        outbound_queue: "asyncio.Queue[tuple[str, dict]]",
        connected_sim_ids_fn: "callable[[], list[str]]",
    ) -> None:
        self._table_store = table_store
        self._waiter_registry = waiter_registry
        self._outbound_queue = outbound_queue
        self._connected_sim_ids_fn = connected_sim_ids_fn

        # trigger_key ("sim_id.table_name") → list of SimCheck instances
        self._registry: dict[str, list[SimCheck]] = {}

        # Active asyncio Tasks
        self._active_tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(self, check: "type[SimCheck] | SimCheck") -> None:
        """
        Register a check class or instance.

        If a class is passed, one instance is created immediately.
        If an instance is passed, it is used directly.
        Both forms are valid for all use cases.
        """
        if isinstance(check, type):
            if not issubclass(check, SimCheck):
                raise TypeError(f"{check} is not a subclass of SimCheck")
            instance = check()
        else:
            if not isinstance(check, SimCheck):
                raise TypeError(f"{check!r} is not a SimCheck instance")
            instance = check

        for trigger in instance.triggers_on:
            self._registry.setdefault(trigger, []).append(instance)
            logger.debug("CheckRunner: registered %s triggered by '%s'",
                         type(instance).__name__, trigger)

    def registered_checks(self) -> dict[str, list[str]]:
        """Return {trigger_key: [check_class_name, ...]} for diagnostics."""
        return {
            key: [type(c).__name__ for c in checks]
            for key, checks in self._registry.items()
        }

    # ------------------------------------------------------------------
    # Notification
    # ------------------------------------------------------------------

    def notify_row(
        self,
        sim_id: str,
        table_name: str,
        row: dict[str, Any],
    ) -> None:
        """
        Called by MessageRouter for each incoming row.
        Fires tasks for all checks triggered by sim_id.table_name.
        """
        trigger_key = f"{sim_id}.{table_name}"
        checks = self._registry.get(trigger_key)
        if not checks:
            return

        for check in checks:
            task = asyncio.create_task(
                self._run_check(check, sim_id, table_name, row),
                name=f"{type(check).__name__}@{row.get('timestamp', '?')}",
            )
            self._active_tasks.add(task)
            task.add_done_callback(self._active_tasks.discard)

    # ------------------------------------------------------------------
    # Shutdown
    # ------------------------------------------------------------------

    async def stop(self) -> None:
        """Cancel all active check tasks and wait for them to finish."""
        if not self._active_tasks:
            return
        tasks = list(self._active_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._active_tasks.clear()
        logger.debug("CheckRunner stopped")

    @property
    def active_task_count(self) -> int:
        return len(self._active_tasks)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _run_check(
        self,
        check: SimCheck,
        sim_id: str,
        table_name: str,
        trigger_row: dict[str, Any],
    ) -> None:
        check_name = type(check).__name__
        context = CheckContext(
            check_name=check_name,
            trigger_sim_id=sim_id,
            trigger_table=table_name,
            table_store=self._table_store,
            waiter_registry=self._waiter_registry,
            outbound_queue=self._outbound_queue,
            connected_sim_ids=self._connected_sim_ids_fn(),
        )
        try:
            await check.run(trigger_row, context)
        except asyncio.CancelledError:
            logger.debug("%s cancelled at ts=%.1f", check_name,
                         trigger_row.get("timestamp", 0.0))
            raise
        except Exception as exc:
            logger.exception(
                "%s raised an unhandled exception at ts=%.1f: %s",
                check_name, trigger_row.get("timestamp", 0.0), exc,
            )
