"""
sim_check.py

Base class for user-defined simulation checks.

Users subclass SimCheck, declare what table(s) trigger the check and
what table(s) it depends on, then implement run().

Example
-------
    class LatencyCheck(SimCheck):
        triggers_on = ("dut.perf_counters",)
        depends_on  = ("bmodel.perf_counters",)

        async def run(self, trigger_row: dict, context: CheckContext) -> None:
            await context.wait_until_advanced(
                sim_id="bmodel",
                table="perf_counters",
                past_ns=trigger_row["timestamp"],
            )
            bmodel_rows = context.query(
                sim_id="bmodel",
                table="perf_counters",
                start_ns=trigger_row["timestamp"] - 10.0,
                end_ns=trigger_row["timestamp"],
            )
            if bmodel_rows and trigger_row["latency"] > bmodel_rows[-1]["latency"] * 1.1:
                await context.error("LATENCY", "DUT exceeds bmodel by >10%", sim_id="dut")
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .check_context import CheckContext


class SimCheck(ABC):
    """
    Base class for all user-defined simulation checks.

    Class attributes
    ----------------
    triggers_on : tuple[str, ...]
        Fully-qualified table names ("sim_id.table_name") whose row arrival
        fires this check.  At least one entry is required.

    depends_on : tuple[str, ...]
        Fully-qualified table names that this check may wait for inside run().
        Declaring them here is informational — it does not prevent the check
        from waiting on other tables via CheckContext.wait_until_advanced().
        It is used by CheckRunner for documentation and future optimisations.
    """

    triggers_on: tuple[str, ...] = ()
    depends_on:  tuple[str, ...] = ()

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        if not cls.triggers_on:
            raise TypeError(
                f"{cls.__name__}: 'triggers_on' must declare at least one table. "
                "Example: triggers_on = ('dut.my_table',)"
            )

    @abstractmethod
    async def run(self, trigger_row: dict, context: "CheckContext") -> None:
        """
        Called once per triggering row.  May suspend with await.

        Parameters
        ----------
        trigger_row : dict
            The row that triggered this check, including 'timestamp' (float ns)
            and all declared columns for that table.
        context : CheckContext
            Provides wait_until_advanced(), query(), latest(), and severity
            reporting methods (error, warning, info, fatal).
        """
