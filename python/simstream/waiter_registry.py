"""
waiter_registry.py

Manages pending asyncio.Futures for SimCheck coroutines that are waiting
for a specific (sim_id, table_name) to advance past a given timestamp.

A waiter says: "wake me when sim_id.table_name has a row with timestamp
greater than past_ns."

This is the mechanism that allows a check triggered at time T to suspend
and resume once a dependent table from another sim has advanced past T.

Thread safety: all methods must be called from the asyncio event loop thread.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field


@dataclass
class _Waiter:
    sim_id: str
    table_name: str
    past_ns: float                 # wake when newest row ts > this value
    future: asyncio.Future         # resolved when condition is met


class WaiterRegistry:
    """
    Registry of pending progress waiters.

    Lifecycle:
      1. A check calls register() to get a Future and suspends on it.
      2. MessageRouter calls notify() each time a new row arrives.
      3. notify() resolves all Futures whose past_ns is now satisfied.
      4. GarbageCollector calls oldest_active_ns() to avoid evicting rows
         that a suspended check might still need to query.
    """

    def __init__(self) -> None:
        # (sim_id, table_name) → list of _Waiter, kept sorted by past_ns ascending
        self._waiters: dict[tuple[str, str], list[_Waiter]] = {}

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(
        self,
        sim_id: str,
        table_name: str,
        past_ns: float,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> asyncio.Future:
        """
        Register a waiter and return a Future that will be resolved when
        sim_id.table_name receives a row with timestamp > past_ns.

        If the condition is already met (the table has already advanced past
        past_ns), the returned Future is resolved immediately.

        loop: the running event loop.  Pass explicitly if calling from a
        non-async context; otherwise asyncio.get_event_loop() is used.
        """
        if loop is None:
            loop = asyncio.get_event_loop()

        future: asyncio.Future = loop.create_future()

        waiter = _Waiter(
            sim_id=sim_id,
            table_name=table_name,
            past_ns=past_ns,
            future=future,
        )
        key = (sim_id, table_name)
        bucket = self._waiters.setdefault(key, [])
        # Insert in sorted order by past_ns so notify() can short-circuit
        inserted = False
        for i, w in enumerate(bucket):
            if past_ns < w.past_ns:
                bucket.insert(i, waiter)
                inserted = True
                break
        if not inserted:
            bucket.append(waiter)

        return future

    # ------------------------------------------------------------------
    # Notification
    # ------------------------------------------------------------------

    def notify(self, sim_id: str, table_name: str, new_row_ts: float) -> int:
        """
        Called by MessageRouter when a new row arrives for (sim_id, table_name).

        Resolves all pending Futures whose past_ns < new_row_ts.
        Returns the number of waiters resolved.
        """
        key = (sim_id, table_name)
        bucket = self._waiters.get(key)
        if not bucket:
            return 0

        resolved = 0
        # Bucket is sorted ascending by past_ns; consume from the front
        while bucket and bucket[0].past_ns < new_row_ts:
            waiter = bucket.pop(0)
            if not waiter.future.done():
                waiter.future.set_result(new_row_ts)
            resolved += 1

        # Clean up empty bucket
        if not bucket:
            del self._waiters[key]

        return resolved

    # ------------------------------------------------------------------
    # GarbageCollector support
    # ------------------------------------------------------------------

    def oldest_active_ns(self) -> float | None:
        """
        Return the smallest past_ns across all pending waiters, or None if
        there are no active waiters.

        The GarbageCollector uses this to ensure it never evicts rows that
        a suspended check may still need to query.
        """
        minimum: float | None = None
        for bucket in self._waiters.values():
            if bucket:
                candidate = bucket[0].past_ns  # sorted, so first is smallest
                if minimum is None or candidate < minimum:
                    minimum = candidate
        return minimum

    # ------------------------------------------------------------------
    # Diagnostics
    # ------------------------------------------------------------------

    def pending_count(self) -> int:
        """Return total number of pending (unresolved) waiters."""
        return sum(len(b) for b in self._waiters.values())

    def pending_tables(self) -> list[tuple[str, str]]:
        """Return all (sim_id, table_name) pairs that have active waiters."""
        return list(self._waiters.keys())

    def cancel_all(self) -> None:
        """
        Cancel all pending Futures.  Called during SimBus shutdown to unblock
        any check coroutines that are still waiting.
        """
        for bucket in self._waiters.values():
            for waiter in bucket:
                if not waiter.future.done():
                    waiter.future.cancel()
        self._waiters.clear()
