"""
garbage_collector.py

Async periodic task that evicts old rows from the TableStore once they are
no longer needed by any pending waiter or the configured retention window.

Eviction rule:
    threshold = min(
        newest_timestamp_across_all - retention_window_ns,
        oldest_active_waiter_ns      # if any waiters are pending
    )

Rows with timestamp < threshold are evicted.

The GarbageCollector never evicts a row that might still be queried by a
suspended SimCheck — the WaiterRegistry's oldest_active_ns() ensures this.
"""

from __future__ import annotations

import asyncio
import logging

from .table_store import TableStore
from .waiter_registry import WaiterRegistry

logger = logging.getLogger(__name__)


class GarbageCollector:
    """
    Runs as an asyncio background task.  Created and started by SimBus.

    Parameters
    ----------
    table_store : TableStore
        The store to evict from.
    waiter_registry : WaiterRegistry
        Consulted to find the oldest timestamp any active waiter still needs.
    retention_window_ns : float
        How many nanoseconds of history to keep regardless of waiters.
        Rows older than (newest_ts - retention_window_ns) are candidates for
        eviction, subject to the waiter floor.
        Default: 1_000_000 ns = 1 ms.
    interval_ns : float
        How frequently to run the eviction pass, in real wall-clock seconds.
        Default: 0.1 s (100 ms).
    """

    def __init__(
        self,
        table_store: TableStore,
        waiter_registry: WaiterRegistry,
        retention_window_ns: float = 1_000_000.0,
        interval_s: float = 0.1,
    ) -> None:
        self._table_store = table_store
        self._waiter_registry = waiter_registry
        self._retention_window_ns = retention_window_ns
        self._interval_s = interval_s
        self._task: asyncio.Task | None = None
        self._total_evicted: int = 0

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Schedule the background eviction task on the running event loop."""
        if self._task is not None and not self._task.done():
            return  # already running
        self._task = asyncio.create_task(self._run(), name="GarbageCollector")

    async def stop(self) -> None:
        """Cancel the background task and wait for it to finish."""
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    async def _run(self) -> None:
        logger.debug("GarbageCollector started (retention=%.1f ns, interval=%.3f s)",
                     self._retention_window_ns, self._interval_s)
        try:
            while True:
                await asyncio.sleep(self._interval_s)
                evicted = self._evict_pass()
                if evicted:
                    logger.debug("GarbageCollector evicted %d rows", evicted)
        except asyncio.CancelledError:
            logger.debug("GarbageCollector stopped (total evicted: %d)", self._total_evicted)
            raise

    def _evict_pass(self) -> int:
        """
        Perform one eviction sweep.  Returns number of rows evicted.
        Safe to call manually (e.g. during shutdown flush).
        """
        newest_ts = self._table_store.newest_timestamp_across_all()
        if newest_ts <= 0.0:
            return 0  # no data yet

        # Floor from retention window
        retention_floor = newest_ts - self._retention_window_ns

        # Floor from active waiters — never evict rows a suspended check needs
        oldest_waiter_ns = self._waiter_registry.oldest_active_ns()

        if oldest_waiter_ns is not None:
            threshold = min(retention_floor, oldest_waiter_ns)
        else:
            threshold = retention_floor

        if threshold <= 0.0:
            return 0

        evicted = self._table_store.evict_before(threshold)
        self._total_evicted += evicted
        return evicted

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def retention_window_ns(self) -> float:
        return self._retention_window_ns

    @retention_window_ns.setter
    def retention_window_ns(self, value: float) -> None:
        if value <= 0:
            raise ValueError("retention_window_ns must be positive")
        self._retention_window_ns = value

    @property
    def total_evicted(self) -> int:
        return self._total_evicted
