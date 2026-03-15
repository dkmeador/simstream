"""
sim_controller.py

SimController is the user-facing API for sending messages from Python
back to one or more simulators.

It places messages onto the shared outbound asyncio.Queue which the
SenderThread drains and sends over ZMQ PUSH sockets.

Two categories of outbound messages:
  - Severity messages  (info / warning / error / fatal)  → trigger UVM reports in SV
  - Scalar messages    (send_scalar)                      → push config/control values to SV
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from .messages import (
    ColType,
    InboundScalarMessage,
    InboundSeverityMessage,
    Severity,
)

logger = logging.getLogger(__name__)


class SimController:
    """
    User-facing API for sending messages back to simulators.

    Parameters
    ----------
    outbound_queue : asyncio.Queue
        Shared with SenderThread.  Items are (sim_id, message_dict).
    connected_sim_ids_fn : callable
        Zero-argument callable returning the current list of connected sim_ids.
        Used for broadcast (sim_id=None) calls.
    """

    def __init__(
        self,
        outbound_queue: "asyncio.Queue[tuple[str, dict]]",
        connected_sim_ids_fn: "callable[[], list[str]]",
    ) -> None:
        self._queue = outbound_queue
        self._connected_sim_ids_fn = connected_sim_ids_fn

    # ------------------------------------------------------------------
    # Severity messages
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
        Use with care — the SV side may immediately halt simulation.
        """
        await self._send_severity(Severity.FATAL, id, message, sim_id)

    # ------------------------------------------------------------------
    # Scalar messages
    # ------------------------------------------------------------------

    async def send_scalar(
        self,
        name: str,
        value: Any,
        col_type: ColType,
        sim_id: str | None = None,
    ) -> None:
        """
        Send a named scalar value to one or all sims.

        Parameters
        ----------
        name : str
            Scalar name; the SV polling code uses this to identify the value.
        value : Any
            The value to send.  Must be compatible with col_type.
        col_type : ColType
            The type of the value.  Self-describing so SV can cast correctly.
        sim_id : str | None
            Target sim.  None broadcasts to all connected sims.
        """
        msg = InboundScalarMessage(name=name, value=value, col_type=col_type)
        targets = self._resolve_targets(sim_id)
        for target in targets:
            await self._queue.put((target, msg.to_dict()))
        logger.debug("send_scalar '%s'=%r (%s) → %s", name, value, col_type.value, targets)

    # ------------------------------------------------------------------
    # Convenience typed scalar senders
    # ------------------------------------------------------------------

    async def send_int(self, name: str, value: int, sim_id: str | None = None) -> None:
        await self.send_scalar(name, int(value), ColType.INT, sim_id)

    async def send_uint(self, name: str, value: int, sim_id: str | None = None) -> None:
        await self.send_scalar(name, int(value), ColType.UINT, sim_id)

    async def send_real(self, name: str, value: float, sim_id: str | None = None) -> None:
        await self.send_scalar(name, float(value), ColType.REAL, sim_id)

    async def send_string(self, name: str, value: str, sim_id: str | None = None) -> None:
        await self.send_scalar(name, str(value), ColType.STRING, sim_id)

    async def send_bool(self, name: str, value: bool, sim_id: str | None = None) -> None:
        await self.send_scalar(name, bool(value), ColType.BOOL, sim_id)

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
        msg = InboundSeverityMessage(severity=severity, id=id, message=message)
        targets = self._resolve_targets(sim_id)
        for target in targets:
            await self._queue.put((target, msg.to_dict()))
        logger.debug("send_severity %s[%s] → %s: %s",
                     severity.value, id, targets, message)

    def _resolve_targets(self, sim_id: str | None) -> list[str]:
        if sim_id is not None:
            return [sim_id]
        return self._connected_sim_ids_fn()
