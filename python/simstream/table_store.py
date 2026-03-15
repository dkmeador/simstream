"""
table_store.py

Append-only, timestamp-indexed storage for table rows received from simulators.

Design notes:
- Each (sim_id, table_name) pair has its own deque of rows.
- Rows are plain dicts with at least a "timestamp" key (float nanoseconds).
- Eviction is performed from the left of the deque (oldest rows) and is
  driven externally by the GarbageCollector, not by this class itself.
- The TableStore is not thread-safe by itself; callers must ensure that
  append/evict/query are called from the asyncio event loop thread only
  (MessageRouter and GarbageCollector both run as asyncio tasks).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .messages import ColumnDef, SchemaMessage


# ---------------------------------------------------------------------------
# Internal per-table state
# ---------------------------------------------------------------------------

@dataclass
class TableEntry:
    sim_id: str
    table_id: int
    table_name: str
    columns: list[ColumnDef]
    rows: deque[dict[str, Any]] = field(default_factory=deque)
    newest_timestamp_ns: float = 0.0   # tracks the most recent row timestamp

    @property
    def fully_qualified_name(self) -> str:
        return f"{self.sim_id}.{self.table_name}"


# ---------------------------------------------------------------------------
# TableStore
# ---------------------------------------------------------------------------

class TableStore:
    """
    Central storage for all table rows received from all simulators.

    Schemas must be registered (via register_schema) before rows can be
    appended for that table.  Attempting to append to an unknown table
    raises KeyError.
    """

    def __init__(self) -> None:
        # Primary index: (sim_id, table_name) → TableEntry
        self._tables: dict[tuple[str, str], TableEntry] = {}
        # Secondary index: (sim_id, table_id) → (sim_id, table_name)
        # Allows fast lookup when a TableRowMessage arrives with only a table_id.
        self._id_index: dict[tuple[str, int], tuple[str, str]] = {}

    # ------------------------------------------------------------------
    # Schema registration
    # ------------------------------------------------------------------

    def register_schema(self, msg: SchemaMessage) -> None:
        """
        Register the schema for a table.  Safe to call more than once for the
        same table (subsequent calls are ignored — schema is immutable after
        first registration).
        """
        key = (msg.sim_id, msg.table_name)
        if key in self._tables:
            return  # already registered; ignore duplicate schema messages

        entry = TableEntry(
            sim_id=msg.sim_id,
            table_id=msg.table_id,
            table_name=msg.table_name,
            columns=list(msg.columns),
        )
        self._tables[key] = entry
        self._id_index[(msg.sim_id, msg.table_id)] = key

    def has_schema(self, sim_id: str, table_name: str) -> bool:
        return (sim_id, table_name) in self._tables

    def get_schema(self, sim_id: str, table_name: str) -> list[ColumnDef]:
        entry = self._get_entry(sim_id, table_name)
        return list(entry.columns)

    def known_tables(self) -> list[tuple[str, str]]:
        """Return all registered (sim_id, table_name) pairs."""
        return list(self._tables.keys())

    def resolve_table_id(self, sim_id: str, table_id: int) -> tuple[str, str] | None:
        """Resolve (sim_id, table_id) → (sim_id, table_name). Returns None if unknown."""
        return self._id_index.get((sim_id, table_id))

    # ------------------------------------------------------------------
    # Row operations
    # ------------------------------------------------------------------

    def append(self, sim_id: str, table_name: str, row: dict[str, Any]) -> None:
        """
        Append a single row to the named table.

        The row must contain a "timestamp" key with a float nanosecond value.
        Raises KeyError if the table schema has not been registered.
        Raises ValueError if the row is missing a timestamp.
        """
        entry = self._get_entry(sim_id, table_name)
        ts = row.get("timestamp")
        if ts is None:
            raise ValueError(
                f"Row for {sim_id}.{table_name} is missing required 'timestamp' key"
            )
        entry.rows.append(row)
        if float(ts) > entry.newest_timestamp_ns:
            entry.newest_timestamp_ns = float(ts)

    def newest_timestamp(self, sim_id: str, table_name: str) -> float:
        """Return the most recent timestamp seen for this table, or 0.0 if empty."""
        entry = self._get_entry(sim_id, table_name)
        return entry.newest_timestamp_ns

    def newest_timestamp_across_all(self) -> float:
        """Return the maximum timestamp seen across all tables and sims."""
        if not self._tables:
            return 0.0
        return max(e.newest_timestamp_ns for e in self._tables.values())

    # ------------------------------------------------------------------
    # Eviction
    # ------------------------------------------------------------------

    def evict_before(self, threshold_ns: float) -> int:
        """
        Evict all rows with timestamp < threshold_ns from every table.
        Returns total number of rows evicted.

        Called by GarbageCollector with a threshold that already accounts
        for the WaiterRegistry's oldest active waiter.
        """
        total = 0
        for entry in self._tables.values():
            while entry.rows:
                ts = entry.rows[0].get("timestamp", 0.0)
                if float(ts) < threshold_ns:
                    entry.rows.popleft()
                    total += 1
                else:
                    break
        return total

    # ------------------------------------------------------------------
    # Query
    # ------------------------------------------------------------------

    def query(
        self,
        sim_id: str,
        table_name: str,
        start_ns: float | None = None,
        end_ns: float | None = None,
    ) -> list[dict[str, Any]]:
        """
        Return rows for (sim_id, table_name) filtered by timestamp range.
        start_ns and end_ns are inclusive.  Omit either to leave that bound open.

        Returns an empty list if the table is unknown or has no rows.
        """
        key = (sim_id, table_name)
        if key not in self._tables:
            return []
        rows = self._tables[key].rows
        result = []
        for row in rows:
            ts = float(row.get("timestamp", 0.0))
            if start_ns is not None and ts < start_ns:
                continue
            if end_ns is not None and ts > end_ns:
                continue
            result.append(row)
        return result

    def latest(
        self,
        sim_id: str,
        table_name: str,
        n: int = 1,
    ) -> list[dict[str, Any]]:
        """
        Return the n most recent rows for (sim_id, table_name).
        Returns fewer than n rows (or an empty list) if not enough rows exist.
        """
        key = (sim_id, table_name)
        if key not in self._tables:
            return []
        rows = self._tables[key].rows
        if n <= 0:
            return []
        # deque supports negative indexing only via conversion; slice from right
        result = list(rows)[-n:]
        return result

    def row_count(self, sim_id: str, table_name: str) -> int:
        """Return the number of rows currently in memory for this table."""
        key = (sim_id, table_name)
        if key not in self._tables:
            return 0
        return len(self._tables[key].rows)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_entry(self, sim_id: str, table_name: str) -> TableEntry:
        key = (sim_id, table_name)
        entry = self._tables.get(key)
        if entry is None:
            raise KeyError(
                f"No schema registered for table '{table_name}' from sim '{sim_id}'. "
                "A SchemaMessage must be received before row data."
            )
        return entry
