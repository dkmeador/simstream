"""
log_manager.py

Writes incoming table rows to disk in Parquet or CSV format for post-simulation
analysis.  Each (sim_id, table_name) pair gets its own file.

File naming convention:
    {output_dir}/{sim_id}.{table_name}.parquet   (or .csv)

Design notes:
- Rows are buffered in memory and flushed periodically (configurable batch size
  and flush interval) to keep Parquet write efficiency high.
- A final flush is performed on close() so no rows are lost at shutdown.
- Parquet uses pyarrow's ParquetWriter for incremental (append) writes.
- CSV uses plain csv.writer; headers are written once on first flush.
- The LogManager is not thread-safe; it must be driven from the asyncio event
  loop thread (MessageRouter calls write() as an async call).
- ColType → pyarrow type mapping is kept minimal and explicit.
"""

from __future__ import annotations

import asyncio
import csv
import logging
import os
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

from .messages import ColumnDef, ColType, SchemaMessage

logger = logging.getLogger(__name__)

# Optional pyarrow import — Parquet is only available if pyarrow is installed
try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    _PYARROW_AVAILABLE = True
except ImportError:
    _PYARROW_AVAILABLE = False


# ---------------------------------------------------------------------------
# Log format enum
# ---------------------------------------------------------------------------

class LogFormat(str, Enum):
    PARQUET = "parquet"
    CSV     = "csv"
    NONE    = "none"   # disables logging (useful for in-memory-only runs)


# ---------------------------------------------------------------------------
# ColType → pyarrow type mapping
# ---------------------------------------------------------------------------

def _col_type_to_pa(col_type: ColType) -> "pa.DataType":
    mapping = {
        ColType.INT:    pa.int64(),
        ColType.UINT:   pa.uint64(),
        ColType.REAL:   pa.float64(),
        ColType.STRING: pa.string(),
        ColType.BOOL:   pa.bool_(),
    }
    return mapping.get(col_type, pa.string())


# ---------------------------------------------------------------------------
# Internal per-table log state
# ---------------------------------------------------------------------------

@dataclass
class _TableLog:
    sim_id: str
    table_name: str
    columns: list[ColumnDef]     # does NOT include implicit timestamp column
    fmt: LogFormat
    file_path: Path
    buffer: list[dict[str, Any]] = field(default_factory=list)

    # Parquet
    _pa_schema: Any = field(default=None, init=False, repr=False)
    _pq_writer: Any = field(default=None, init=False, repr=False)

    # CSV
    _csv_file: Any = field(default=None, init=False, repr=False)
    _csv_writer: Any = field(default=None, init=False, repr=False)
    _csv_header_written: bool = field(default=False, init=False)

    @property
    def all_column_names(self) -> list[str]:
        """timestamp first, then declared columns."""
        return ["timestamp"] + [c.name for c in self.columns]

    def build_pa_schema(self) -> "pa.Schema":
        if not _PYARROW_AVAILABLE:
            raise RuntimeError("pyarrow is required for Parquet logging")
        fields = [pa.field("timestamp", pa.float64())]
        for col in self.columns:
            fields.append(pa.field(col.name, _col_type_to_pa(col.col_type)))
        return pa.schema(fields)

    def close(self) -> None:
        if self._pq_writer is not None:
            try:
                self._pq_writer.close()
            except Exception:
                pass
            self._pq_writer = None
        if self._csv_file is not None:
            try:
                self._csv_file.close()
            except Exception:
                pass
            self._csv_file = None


# ---------------------------------------------------------------------------
# LogManager
# ---------------------------------------------------------------------------

class LogManager:
    """
    Manages file-based logging of table rows to Parquet or CSV.

    Parameters
    ----------
    output_dir : str | Path
        Directory where log files are written.  Created if it does not exist.
    fmt : LogFormat
        Output format.  Use LogFormat.NONE to disable logging.
    flush_batch_size : int
        Flush each table's buffer after this many rows accumulate.
    flush_interval_s : float
        Also flush on this wall-clock interval (seconds) regardless of batch size.
    """

    def __init__(
        self,
        output_dir: str | Path = "sim_logs",
        fmt: LogFormat = LogFormat.PARQUET,
        flush_batch_size: int = 1000,
        flush_interval_s: float = 5.0,
    ) -> None:
        self._output_dir = Path(output_dir)
        self._fmt = fmt
        self._flush_batch_size = flush_batch_size
        self._flush_interval_s = flush_interval_s
        self._logs: dict[tuple[str, str], _TableLog] = {}
        self._flush_task: asyncio.Task | None = None

        if fmt != LogFormat.NONE:
            self._output_dir.mkdir(parents=True, exist_ok=True)
            if fmt == LogFormat.PARQUET and not _PYARROW_AVAILABLE:
                raise RuntimeError(
                    "pyarrow is required for Parquet logging. "
                    "Install it with: pip install pyarrow"
                )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Start the periodic background flush task."""
        if self._fmt == LogFormat.NONE:
            return
        if self._flush_task is not None and not self._flush_task.done():
            return
        self._flush_task = asyncio.create_task(
            self._periodic_flush(), name="LogManager.periodic_flush"
        )

    async def close(self) -> None:
        """Flush all pending buffers and close all file handles."""
        if self._flush_task and not self._flush_task.done():
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass

        for log in self._logs.values():
            self._flush_log(log)
            log.close()
        self._logs.clear()
        logger.debug("LogManager closed")

    # ------------------------------------------------------------------
    # Schema registration
    # ------------------------------------------------------------------

    def register_schema(self, msg: SchemaMessage) -> None:
        """
        Register the schema for a table so the LogManager knows column types.
        Must be called before write() for a given table.
        Safe to call multiple times (subsequent calls are no-ops).
        """
        if self._fmt == LogFormat.NONE:
            return
        key = (msg.sim_id, msg.table_name)
        if key in self._logs:
            return

        file_path = self._output_dir / f"{msg.sim_id}.{msg.table_name}.{self._fmt.value}"
        log = _TableLog(
            sim_id=msg.sim_id,
            table_name=msg.table_name,
            columns=list(msg.columns),
            fmt=self._fmt,
            file_path=file_path,
        )
        self._logs[key] = log
        logger.debug("LogManager registered table %s.%s → %s",
                     msg.sim_id, msg.table_name, file_path)

    # ------------------------------------------------------------------
    # Row writing
    # ------------------------------------------------------------------

    def write(self, sim_id: str, table_name: str, row: dict[str, Any]) -> None:
        """
        Buffer a row for the given table.  Flushes if the buffer is full.
        Must be called after register_schema for this table.
        """
        if self._fmt == LogFormat.NONE:
            return
        key = (sim_id, table_name)
        log = self._logs.get(key)
        if log is None:
            logger.warning("LogManager: write() called before register_schema for %s.%s",
                           sim_id, table_name)
            return
        log.buffer.append(row)
        if len(log.buffer) >= self._flush_batch_size:
            self._flush_log(log)

    # ------------------------------------------------------------------
    # Flush
    # ------------------------------------------------------------------

    def flush_all(self) -> None:
        """Synchronously flush all table buffers."""
        for log in self._logs.values():
            self._flush_log(log)

    def _flush_log(self, log: _TableLog) -> None:
        if not log.buffer:
            return
        try:
            if log.fmt == LogFormat.PARQUET:
                self._flush_parquet(log)
            elif log.fmt == LogFormat.CSV:
                self._flush_csv(log)
        except Exception as exc:
            logger.error("LogManager flush error for %s.%s: %s",
                         log.sim_id, log.table_name, exc)
        finally:
            log.buffer.clear()

    def _flush_parquet(self, log: _TableLog) -> None:
        if log._pa_schema is None:
            log._pa_schema = log.build_pa_schema()

        # Build column arrays
        col_names = log.all_column_names
        columns: dict[str, list] = {name: [] for name in col_names}
        for row in log.buffer:
            for name in col_names:
                columns[name].append(row.get(name))

        arrays = []
        for field_def in log._pa_schema:
            arrays.append(pa.array(columns[field_def.name], type=field_def.type))
        table = pa.table(dict(zip(log._pa_schema.names, arrays)), schema=log._pa_schema)

        if log._pq_writer is None:
            log._pq_writer = pq.ParquetWriter(str(log.file_path), log._pa_schema)
        log._pq_writer.write_table(table)

    def _flush_csv(self, log: _TableLog) -> None:
        if log._csv_file is None:
            log._csv_file = open(log.file_path, "w", newline="", encoding="utf-8")
            log._csv_writer = csv.DictWriter(
                log._csv_file,
                fieldnames=log.all_column_names,
                extrasaction="ignore",
            )
        if not log._csv_header_written:
            log._csv_writer.writeheader()
            log._csv_header_written = True
        log._csv_writer.writerows(log.buffer)
        log._csv_file.flush()

    async def _periodic_flush(self) -> None:
        try:
            while True:
                await asyncio.sleep(self._flush_interval_s)
                self.flush_all()
        except asyncio.CancelledError:
            raise
