"""
check_context.py

CheckContext is the object passed to SimCheck.run().  It provides:

  - wait_until_advanced()  — suspend until a table has advanced past a timestamp
  - query()                — retrieve rows from TableStore by timestamp range
  - latest()               — retrieve the N most recent rows from a table
  - error/warning/info/fatal — send a UVM severity message back to one or all sims

Each check invocation gets its own CheckContext instance so its trigger
timestamp and identity are scoped correctly.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from .messages import InboundSeverityMessage, Severity
from .table_store import TableStore
from .waiter_registry import WaiterRegistry

logger = logging.getLogger(__name__)


class CheckContext:
    """
    Passed to SimCheck.run() on each invocation.

    Parameters
    ----------
    check_name : str
        Name of the check class, used for logging.
    trigger_sim_id : str
        sim_id of the sim that produced the triggering row.
    trigger_table : str
        table_name of the table that produced the triggering row.
    table_store : TableStore
    waiter_registry : WaiterRegistry
    outbound_queue : asyncio.Queue
        Queue shared with SenderThread.  Severity/inbound-scalar messages
        are placed here to be sent over ZMQ PUSH sockets.
    connected_sim_ids : list[str]
        All sim_ids currently connected, used when sim_id=None (broadcast).
    """

    def __init__(
        self,
        check_name: str,
        trigger_sim_id: str,
        trigger_table: str,
        table_store: TableStore,
        waiter_registry: WaiterRegistry,
        outbound_queue: "asyncio.Queue[tuple[str, dict]]",
        connected_sim_ids: list[str],
    ) -> None:
        self._check_name = check_name
        self._trigger_sim_id = trigger_sim_id
        self._trigger_table = trigger_table
        self._table_store = table_store
        self._waiter_registry = waiter_registry
        self._outbound_queue = outbound_queue
        self._connected_sim_ids = list(connected_sim_ids)

    # ------------------------------------------------------------------
    # Progress waiting
    # ------------------------------------------------------------------

    async def wait_until_advanced(
        self,
        sim_id: str,
        table: str,
        past_ns: float,
        timeout_ns: float | None = None,
    ) -> bool:
        """
        Suspend this check coroutine until sim_id.table has received at least
        one row with timestamp > past_ns.

        Parameters
        ----------
        sim_id : str
        table : str
        past_ns : float
            The timestamp the table must advance beyond.
        timeout_ns : float | None
            If provided, the wait will be abandoned after this many nanoseconds
            of *simulator time* have elapsed (i.e. the newest timestamp across
            all tables exceeds past_ns + timeout_ns).  This is a best-effort
            check performed on wake; it does not use wall-clock time.
            Pass None (default) to wait indefinitely.

        Returns
        -------
        bool
            True if the table advanced as required.
            False if the wait was abandoned due to timeout.
        """
        # Check if already satisfied
        current_newest = self._table_store.newest_timestamp(sim_id, table)
        if current_newest > past_ns:
            return True

        future = self._waiter_registry.register(sim_id, table, past_ns)
        try:
            await future
        except asyncio.CancelledError:
            logger.debug("%s: wait_until_advanced cancelled for %s.%s",
                         self._check_name, sim_id, table)
            return False

        if timeout_ns is not None:
            global_newest = self._table_store.newest_timestamp_across_all()
            if global_newest > past_ns + timeout_ns:
                logger.debug(
                    "%s: wait_until_advanced timed out for %s.%s (past_ns=%.1f, timeout_ns=%.1f)",
                    self._check_name, sim_id, table, past_ns, timeout_ns,
                )
                return False

        return True

    # ------------------------------------------------------------------
    # Data queries
    # ------------------------------------------------------------------

    def query(
        self,
        sim_id: str,
        table: str,
        start_ns: float | None = None,
        end_ns: float | None = None,
    ) -> list[dict[str, Any]]:
        """
        Return rows from sim_id.table within the inclusive timestamp range
        [start_ns, end_ns].  Either bound may be omitted.
        """
        return self._table_store.query(sim_id, table, start_ns, end_ns)

    def latest(
        self,
        sim_id: str,
        table: str,
        n: int = 1,
    ) -> list[dict[str, Any]]:
        """Return the n most recent rows from sim_id.table."""
        return self._table_store.latest(sim_id, table, n)

    # ------------------------------------------------------------------
    # Severity reporting
    # ------------------------------------------------------------------

    async def info(
        self,
        id: str,
        message: str,
        sim_id: str | None = None,
    ) -> None:
        """Send a UVM_INFO message to one or all sims."""
        await self._send_severity(Severity.INFO, id, message, sim_id)

    async def warning(
        self,
        id: str,
        message: str,
        sim_id: str | None = None,
    ) -> None:
        """Send a UVM_WARNING message to one or all sims."""
        await self._send_severity(Severity.WARNING, id, message, sim_id)

    async def error(
        self,
        id: str,
        message: str,
        sim_id: str | None = None,
    ) -> None:
        """Send a UVM_ERROR message to one or all sims."""
        await self._send_severity(Severity.ERROR, id, message, sim_id)

    async def fatal(
        self,
        id: str,
        message: str,
        sim_id: str | None = None,
    ) -> None:
        """
        Send a UVM_FATAL message to one or all sims.
        The SV sim_stream_agent decides how to handle it (typically calls
        `uvm_fatal which halts simulation).
        """
        await self._send_severity(Severity.FATAL, id, message, sim_id)

    # ------------------------------------------------------------------
    # Properties accessible in checks
    # ------------------------------------------------------------------

    @property
    def trigger_sim_id(self) -> str:
        return self._trigger_sim_id

    @property
    def trigger_table(self) -> str:
        return self._trigger_table

    @property
    def connected_sim_ids(self) -> list[str]:
        return list(self._connected_sim_ids)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _send_severity(
        self,
        severity: Severity,
        id: str,
        message: str,
        sim_id: str | None,
    ) -> None:
        targets = [sim_id] if sim_id is not None else self._connected_sim_ids
        msg = InboundSeverityMessage(severity=severity, id=id, message=message)
        for target in targets:
            await self._outbound_queue.put((target, msg.to_dict()))
        logger.debug("%s: sent %s[%s] → %s: %s",
                     self._check_name, severity.value, id, targets, message)
