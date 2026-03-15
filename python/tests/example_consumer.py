#!/usr/bin/env python3
"""
example_consumer.py

Connects to the mock SV publisher and demonstrates the full SimStream
Python stack:

  - SimBus wiring two sims (dut + bmodel)
  - LatencyCheck: triggers on dut.perf_counters, waits for bmodel to
    advance past the trigger timestamp, then compares latency values
  - ThroughputCheck: triggers on dut.perf_counters, no cross-sim dependency
  - BusEventLogger: triggers on dut.bus_events, logs to console
  - Post-run table query against the in-memory TableStore

Run alongside mock_sv_publisher.py:
    Terminal 1:  python mock_sv_publisher.py
    Terminal 2:  python example_consumer.py

Dependencies: pyzmq, msgpack, pyarrow (optional)
"""

from __future__ import annotations

import asyncio
import logging
import sys
import os

# Allow running from the tests/ directory without installing the package
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from simstream import (
    CheckContext,
    SimBus,
    SimCheck,
    SimConfig,
)
from simstream.log_manager import LogFormat

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)
log = logging.getLogger("consumer")


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------

class LatencyCheck(SimCheck):
    """
    Fires on every dut.perf_counters row.
    Waits for bmodel.perf_counters to advance past the trigger timestamp,
    then checks that DUT latency is within 10% of the bmodel reference.
    """
    triggers_on = ("dut.perf_counters",)
    depends_on  = ("bmodel.perf_counters",)

    async def run(self, trigger_row: dict, context: CheckContext) -> None:
        trigger_ts = trigger_row["timestamp"]

        # Wait until bmodel has data past this timestamp
        advanced = await context.wait_until_advanced(
            sim_id="bmodel",
            table="perf_counters",
            past_ns=trigger_ts,
            timeout_ns=50_000.0,   # give up if bmodel is >50 µs behind
        )

        if not advanced:
            await context.warning(
                "LATENCY_TIMEOUT",
                f"bmodel did not advance past {trigger_ts:.1f} ns within timeout",
                sim_id="dut",
            )
            return

        # Query the most recent bmodel row at or before this timestamp
        bmodel_rows = context.query(
            sim_id="bmodel",
            table="perf_counters",
            start_ns=trigger_ts - 20.0,
            end_ns=trigger_ts + 20.0,
        )

        if not bmodel_rows:
            return  # no reference data in window, skip silently

        bmodel_latency = bmodel_rows[-1]["latency"]
        dut_latency    = trigger_row["latency"]
        threshold      = bmodel_latency * 1.1

        if dut_latency > threshold:
            await context.error(
                "LATENCY_EXCEEDED",
                f"DUT latency {dut_latency:.2f} ns exceeds bmodel "
                f"{bmodel_latency:.2f} ns by >{(dut_latency/bmodel_latency - 1)*100:.0f}% "
                f"at t={trigger_ts:.1f} ns",
                sim_id="dut",
            )


class ThroughputCheck(SimCheck):
    """
    Fires on every dut.perf_counters row.
    No cross-sim dependency — just checks throughput > 500.
    """
    triggers_on = ("dut.perf_counters",)

    async def run(self, trigger_row: dict, context: CheckContext) -> None:
        tp = trigger_row.get("throughput", 0)
        if tp < 500:
            await context.error(
                "THROUGHPUT_LOW",
                f"DUT throughput {tp} is below minimum threshold 500 "
                f"at t={trigger_row['timestamp']:.1f} ns",
                sim_id="dut",
            )


class BusEventLogger(SimCheck):
    """
    Fires on every dut.bus_events row.
    Just logs to console — no errors sent back to SV.
    """
    triggers_on = ("dut.bus_events",)

    async def run(self, trigger_row: dict, context: CheckContext) -> None:
        log.info(
            "BUS EVENT  t=%.1f ns  id=%d  name=%s",
            trigger_row["timestamp"],
            trigger_row.get("event_id", -1),
            trigger_row.get("event_name", "?"),
        )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    bus = SimBus(
        sims=[
            SimConfig("dut",    pub="tcp://localhost:5555", pull="tcp://localhost:5560"),
            SimConfig("bmodel", pub="tcp://localhost:5556", pull="tcp://localhost:5561"),
        ],
        log_format=LogFormat.CSV,     # change to PARQUET if pyarrow is installed
        log_dir="sim_logs",
        retention_window_ns=10_000.0, # keep 10 µs of history in memory
        gc_interval_s=0.5,
    )

    bus.register_check(LatencyCheck)
    bus.register_check(ThroughputCheck)
    bus.register_check(BusEventLogger)

    log.info("Connecting to mock publisher...")

    async with bus:
        log.info("SimBus running — waiting for data (Ctrl-C to stop)")

        try:
            # Run for 30 seconds or until interrupted
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            pass

        # ---------------------------------------------------------------
        # Post-run: query the in-memory TableStore
        # ---------------------------------------------------------------
        log.info("--- Post-run TableStore query ---")

        known = bus.table_store.known_tables()
        log.info("Known tables: %s", known)

        for sim_id, table_name in known:
            count = bus.table_store.row_count(sim_id, table_name)
            recent = bus.table_store.latest(sim_id, table_name, n=3)
            log.info(
                "  %s.%s: %d rows in memory, latest 3 timestamps: %s",
                sim_id, table_name, count,
                [f"{r['timestamp']:.1f}" for r in recent],
            )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Stopped")
