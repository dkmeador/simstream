#!/usr/bin/env python3
"""
mock_sv_publisher.py

Mimics what the C++ DPI layer (SimStream) does from the SV side.

Runs two mock simulators:
  - "dut"    on PUB tcp://*:5555  / PULL tcp://localhost:5560
  - "bmodel" on PUB tcp://*:5556  / PULL tcp://localhost:5561

Each sim publishes:
  1. Schema messages for two tables:
       perf_counters  — latency (real), throughput (uint), active (bool)
       bus_events     — event_id (int), event_name (string)
  2. Periodic table row batches at an increasing simulated timestamp
  3. Occasional scalar signals

The "dut" intentionally emits a latency spike at t=5000 ns so the example
LatencyCheck fires an error back.  The mock also receives inbound messages
on its PULL socket and prints them so you can verify the round-trip.

Usage
-----
    # Terminal 1 — start the mock publisher
    python mock_sv_publisher.py

    # Terminal 2 — start the Python consumer (example_consumer.py)
    python example_consumer.py

Both processes should run concurrently.  Stop with Ctrl-C.

Dependencies: pyzmq, msgpack  (pip install pyzmq msgpack)
"""

from __future__ import annotations

import argparse
import logging
import random
import threading
import time
from dataclasses import dataclass, field
from typing import Any

import msgpack
import zmq

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
)
log = logging.getLogger("mock_sv")


# ---------------------------------------------------------------------------
# Wire-format helpers — mirror exactly what MsgPackBuilder.h produces
# ---------------------------------------------------------------------------

def _pack(d: dict) -> bytes:
    return msgpack.packb(d, use_bin_type=True)


def schema_msg(sim_id: str, table_id: int, table_name: str,
               columns: list[dict]) -> tuple[bytes, bytes]:
    """Return (topic_bytes, payload_bytes) ready to send as two ZMQ frames."""
    topic = f"{sim_id}.schema".encode()
    payload = _pack({
        "msg_type":   "schema",
        "sim_id":     sim_id,
        "table_id":   table_id,
        "table_name": table_name,
        "columns":    columns,
    })
    return topic, payload


def table_row_msg(sim_id: str, table_id: int,
                  rows: list[dict]) -> tuple[bytes, bytes]:
    topic = f"{sim_id}.table".encode()
    payload = _pack({
        "msg_type": "table_row",
        "sim_id":   sim_id,
        "table_id": table_id,
        "rows":     rows,
    })
    return topic, payload


def scalar_msg(sim_id: str, name: str, value: Any, col_type: str,
               timestamp_ns: float) -> tuple[bytes, bytes]:
    topic = f"{sim_id}.scalar".encode()
    payload = _pack({
        "msg_type":     "scalar",
        "sim_id":       sim_id,
        "name":         name,
        "value":        value,
        "col_type":     col_type,
        "timestamp_ns": timestamp_ns,
    })
    return topic, payload


# ---------------------------------------------------------------------------
# Column definitions used in schema messages
# ---------------------------------------------------------------------------

PERF_COLS = [
    {"name": "latency",    "col_type": "real"},
    {"name": "throughput", "col_type": "uint"},
    {"name": "active",     "col_type": "bool"},
]

BUS_COLS = [
    {"name": "event_id",   "col_type": "int"},
    {"name": "event_name", "col_type": "string"},
]

TABLE_PERF = 1
TABLE_BUS  = 2


# ---------------------------------------------------------------------------
# Inbound listener — runs in a background thread, prints received messages
# ---------------------------------------------------------------------------

class InboundListener(threading.Thread):
    """Non-blocking PULL socket that prints inbound messages from Python."""

    def __init__(self, sim_id: str, pull_endpoint: str, ctx: zmq.Context) -> None:
        super().__init__(name=f"InboundListener-{sim_id}", daemon=True)
        self._sim_id = sim_id
        self._pull_endpoint = pull_endpoint
        self._ctx = ctx
        self._stop = threading.Event()

    def run(self) -> None:
        sock: zmq.Socket = self._ctx.socket(zmq.PULL)
        sock.bind(self._pull_endpoint)
        sock.setsockopt(zmq.RCVTIMEO, 200)  # ms poll interval
        log.info("[%s] PULL socket bound on %s", self._sim_id, self._pull_endpoint)
        try:
            while not self._stop.is_set():
                try:
                    raw = sock.recv()
                except zmq.Again:
                    continue
                try:
                    msg = msgpack.unpackb(raw, raw=False)
                    self._handle(msg)
                except Exception as exc:
                    log.warning("[%s] inbound decode error: %s", self._sim_id, exc)
        finally:
            sock.close()

    def _handle(self, msg: dict) -> None:
        mt = msg.get("msg_type", "?")
        if mt == "severity":
            log.warning(
                "[%s] ← INBOUND SEVERITY  [%s] %s: %s",
                self._sim_id,
                msg.get("severity", "?").upper(),
                msg.get("id", ""),
                msg.get("message", ""),
            )
        elif mt == "inbound_scalar":
            log.info(
                "[%s] ← INBOUND SCALAR  %s = %r (%s)",
                self._sim_id,
                msg.get("name"),
                msg.get("value"),
                msg.get("col_type"),
            )
        else:
            log.info("[%s] ← INBOUND UNKNOWN  %s", self._sim_id, msg)

    def stop(self) -> None:
        self._stop.set()


# ---------------------------------------------------------------------------
# MockSimulator — one instance per simulated sim_id
# ---------------------------------------------------------------------------

@dataclass
class MockSimConfig:
    sim_id: str
    pub_bind: str     # ZMQ endpoint to bind the PUB socket on
    pull_bind: str    # ZMQ endpoint to bind the PULL socket on
    # How much to add to latency to simulate a spike at t=5000 ns
    latency_base_ns: float = 1.0
    latency_spike_at_ns: float = 5000.0
    latency_spike_value: float = 50.0   # will trigger check if > bmodel * 1.1


class MockSimulator:
    """
    Simulates one SystemVerilog process.

    Publishes schema once, then publishes rows in a loop at a configurable
    tick rate.  Each tick advances the simulated timestamp.
    """

    def __init__(self, cfg: MockSimConfig, ctx: zmq.Context) -> None:
        self._cfg = cfg
        self._ctx = ctx

        # PUB socket
        self._pub: zmq.Socket = ctx.socket(zmq.PUB)
        self._pub.set(zmq.SNDHWM, 10000)
        self._pub.bind(cfg.pub_bind)

        # Inbound listener thread
        self._listener = InboundListener(cfg.sim_id, cfg.pull_bind, ctx)

        self._timestamp_ns: float = 0.0

    def start(self) -> None:
        self._listener.start()
        # ZMQ PUB needs a moment for subscribers to connect
        time.sleep(0.5)
        self._send_schemas()
        log.info("[%s] schemas sent", self._cfg.sim_id)

    def stop(self) -> None:
        self._listener.stop()
        self._pub.close()

    def tick(self, delta_ns: float = 10.0, batch_size: int = 4) -> None:
        """
        Advance simulation by delta_ns and emit a batch of rows.
        batch_size rows are emitted for perf_counters per tick.
        One bus_event is emitted every 5 ticks.
        """
        rows_perf = []
        for i in range(batch_size):
            self._timestamp_ns += delta_ns / batch_size
            latency = self._compute_latency()
            rows_perf.append({
                "timestamp":  self._timestamp_ns,
                "latency":    latency,
                "throughput": random.randint(800, 1200),
                "active":     True,
            })

        self._send(*table_row_msg(
            self._cfg.sim_id, TABLE_PERF, rows_perf
        ))

        # Bus event every 5 ticks
        tick_count = int(self._timestamp_ns / delta_ns)
        if tick_count % 5 == 0:
            self._send(*table_row_msg(
                self._cfg.sim_id, TABLE_BUS, [{
                    "timestamp":  self._timestamp_ns,
                    "event_id":   tick_count,
                    "event_name": f"BUS_OP_{tick_count % 8}",
                }]
            ))

        # Emit a scalar every 10 ticks
        if tick_count % 10 == 0:
            self._send(*scalar_msg(
                self._cfg.sim_id, "sim_progress",
                self._timestamp_ns, "real", self._timestamp_ns
            ))

    @property
    def timestamp_ns(self) -> float:
        return self._timestamp_ns

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _send_schemas(self) -> None:
        self._send(*schema_msg(
            self._cfg.sim_id, TABLE_PERF, "perf_counters", PERF_COLS
        ))
        self._send(*schema_msg(
            self._cfg.sim_id, TABLE_BUS, "bus_events", BUS_COLS
        ))

    def _compute_latency(self) -> float:
        """Return baseline latency with a spike at the configured timestamp."""
        base = self._cfg.latency_base_ns + random.gauss(0, 0.1)
        if abs(self._timestamp_ns - self._cfg.latency_spike_at_ns) < 20.0:
            return self._cfg.latency_spike_value
        return max(0.1, base)

    def _send(self, topic: bytes, payload: bytes) -> None:
        try:
            self._pub.send_multipart([topic, payload], zmq.NOBLOCK)
        except zmq.Again:
            log.warning("[%s] PUB HWM reached, frame dropped", self._cfg.sim_id)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="SimStream mock SV publisher")
    parser.add_argument("--tick-rate", type=float, default=50.0,
                        help="Ticks per second (default 50)")
    parser.add_argument("--tick-delta-ns", type=float, default=10.0,
                        help="Simulated ns advanced per tick (default 10)")
    parser.add_argument("--max-ticks", type=int, default=0,
                        help="Stop after N ticks (0 = run forever)")
    args = parser.parse_args()

    ctx = zmq.Context()

    dut = MockSimulator(
        MockSimConfig(
            sim_id="dut",
            pub_bind="tcp://*:5555",
            pull_bind="tcp://*:5560",
            latency_base_ns=1.0,
            latency_spike_at_ns=5000.0,
            latency_spike_value=50.0,    # intentional spike — 50x bmodel
        ),
        ctx,
    )

    bmodel = MockSimulator(
        MockSimConfig(
            sim_id="bmodel",
            pub_bind="tcp://*:5556",
            pull_bind="tcp://*:5561",
            latency_base_ns=1.0,
            latency_spike_at_ns=99999999.0,  # no spike in bmodel
        ),
        ctx,
    )

    dut.start()
    bmodel.start()

    log.info("Mock publisher running — Ctrl-C to stop")
    log.info("  DUT    PUB=tcp://*:5555  PULL=tcp://*:5560")
    log.info("  BMODEL PUB=tcp://*:5556  PULL=tcp://*:5561")

    interval = 1.0 / args.tick_rate
    tick = 0

    try:
        while True:
            dut.tick(delta_ns=args.tick_delta_ns)
            bmodel.tick(delta_ns=args.tick_delta_ns)
            tick += 1
            if args.max_ticks and tick >= args.max_ticks:
                log.info("Reached max ticks (%d), stopping", args.max_ticks)
                break
            time.sleep(interval)

    except KeyboardInterrupt:
        log.info("Interrupted")
    finally:
        dut.stop()
        bmodel.stop()
        ctx.term()
        log.info("Mock publisher stopped  (dut=%.1f ns  bmodel=%.1f ns)",
                 dut.timestamp_ns, bmodel.timestamp_ns)


if __name__ == "__main__":
    main()
