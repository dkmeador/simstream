"""
messages.py

Dataclasses for all messages flowing through the SimStream system.

Message flow:
  SV → Python:  SchemaMessage, TableRowMessage, ScalarMessage
  Python → SV:  InboundScalarMessage, InboundSeverityMessage
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


# ---------------------------------------------------------------------------
# Message type tags — embedded in every msgpack payload as "msg_type"
# ---------------------------------------------------------------------------

class MsgType(str, Enum):
    SCHEMA       = "schema"       # table column definitions (sent once per table)
    TABLE_ROW    = "table_row"    # one or more rows for a registered table
    SCALAR       = "scalar"       # a single named value with timestamp
    SEVERITY     = "severity"     # Python → SV: UVM severity signal
    INBOUND_SCALAR = "inbound_scalar"  # Python → SV: scalar config/control value


# ---------------------------------------------------------------------------
# Column types — used in SchemaMessage and self-describing scalar payloads
# ---------------------------------------------------------------------------

class ColType(str, Enum):
    INT    = "int"
    UINT   = "uint"
    REAL   = "real"
    STRING = "string"
    BOOL   = "bool"


# ---------------------------------------------------------------------------
# Severity levels — mirrors UVM reporting severity
# ---------------------------------------------------------------------------

class Severity(str, Enum):
    INFO    = "info"
    WARNING = "warning"
    ERROR   = "error"
    FATAL   = "fatal"


# ---------------------------------------------------------------------------
# Outbound messages: SV → Python
# ---------------------------------------------------------------------------

@dataclass
class ColumnDef:
    """A single column definition within a SchemaMessage."""
    name: str
    col_type: ColType

    def to_dict(self) -> dict:
        return {"name": self.name, "col_type": self.col_type.value}

    @classmethod
    def from_dict(cls, d: dict) -> ColumnDef:
        return cls(name=d["name"], col_type=ColType(d["col_type"]))


@dataclass
class SchemaMessage:
    """
    Sent once per table before any row data.
    Establishes the column names and types for a table.

    The 'timestamp' column is implicit — every table has one and it is
    always a REAL (float nanoseconds). It does not need to appear in columns.
    """
    msg_type: MsgType = field(default=MsgType.SCHEMA, init=False)
    sim_id: str = ""
    table_id: int = 0
    table_name: str = ""
    columns: list[ColumnDef] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "msg_type":   self.msg_type.value,
            "sim_id":     self.sim_id,
            "table_id":   self.table_id,
            "table_name": self.table_name,
            "columns":    [c.to_dict() for c in self.columns],
        }

    @classmethod
    def from_dict(cls, d: dict) -> SchemaMessage:
        msg = cls()
        msg.sim_id     = d["sim_id"]
        msg.table_id   = d["table_id"]
        msg.table_name = d["table_name"]
        msg.columns    = [ColumnDef.from_dict(c) for c in d.get("columns", [])]
        return msg


@dataclass
class TableRowMessage:
    """
    One or more rows for a previously registered table.
    Each row is a dict of {column_name: value}.
    Every row must contain a "timestamp" key (float nanoseconds).
    """
    msg_type: MsgType = field(default=MsgType.TABLE_ROW, init=False)
    sim_id: str = ""
    table_id: int = 0
    rows: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "msg_type": self.msg_type.value,
            "sim_id":   self.sim_id,
            "table_id": self.table_id,
            "rows":     self.rows,
        }

    @classmethod
    def from_dict(cls, d: dict) -> TableRowMessage:
        msg = cls()
        msg.sim_id   = d["sim_id"]
        msg.table_id = d["table_id"]
        msg.rows     = d.get("rows", [])
        return msg


@dataclass
class ScalarMessage:
    """
    A single named scalar value with a simulator timestamp.
    Self-describing: carries its own ColType.
    Used for lightweight signal streaming outbound from SV.
    """
    msg_type: MsgType = field(default=MsgType.SCALAR, init=False)
    sim_id: str = ""
    name: str = ""
    value: Any = None
    col_type: ColType = ColType.REAL
    timestamp_ns: float = 0.0

    def to_dict(self) -> dict:
        return {
            "msg_type":     self.msg_type.value,
            "sim_id":       self.sim_id,
            "name":         self.name,
            "value":        self.value,
            "col_type":     self.col_type.value,
            "timestamp_ns": self.timestamp_ns,
        }

    @classmethod
    def from_dict(cls, d: dict) -> ScalarMessage:
        msg = cls()
        msg.sim_id       = d["sim_id"]
        msg.name         = d["name"]
        msg.value        = d["value"]
        msg.col_type     = ColType(d["col_type"])
        msg.timestamp_ns = float(d["timestamp_ns"])
        return msg


# ---------------------------------------------------------------------------
# Inbound messages: Python → SV
# ---------------------------------------------------------------------------

@dataclass
class InboundSeverityMessage:
    """
    Sent from Python to SV to trigger a UVM report.
    SV maps severity → uvm_info / uvm_warning / uvm_error / uvm_fatal.
    """
    msg_type: MsgType = field(default=MsgType.SEVERITY, init=False)
    severity: Severity = Severity.INFO
    id: str = ""
    message: str = ""

    def to_dict(self) -> dict:
        return {
            "msg_type": self.msg_type.value,
            "severity": self.severity.value,
            "id":       self.id,
            "message":  self.message,
        }

    @classmethod
    def from_dict(cls, d: dict) -> InboundSeverityMessage:
        msg = cls()
        msg.severity = Severity(d["severity"])
        msg.id       = d["id"]
        msg.message  = d["message"]
        return msg


@dataclass
class InboundScalarMessage:
    """
    Sent from Python to SV to push a configuration or control scalar.
    Self-describing: carries its own ColType so SV knows how to interpret value.
    """
    msg_type: MsgType = field(default=MsgType.INBOUND_SCALAR, init=False)
    name: str = ""
    value: Any = None
    col_type: ColType = ColType.REAL

    def to_dict(self) -> dict:
        return {
            "msg_type": self.msg_type.value,
            "name":     self.name,
            "value":    self.value,
            "col_type": self.col_type.value,
        }

    @classmethod
    def from_dict(cls, d: dict) -> InboundScalarMessage:
        msg = cls()
        msg.name     = d["name"]
        msg.value    = d["value"]
        msg.col_type = ColType(d["col_type"])
        return msg


# ---------------------------------------------------------------------------
# Deserializer — dispatch from raw dict to typed message
# ---------------------------------------------------------------------------

_OUTBOUND_REGISTRY: dict[str, type] = {
    MsgType.SCHEMA.value:    SchemaMessage,
    MsgType.TABLE_ROW.value: TableRowMessage,
    MsgType.SCALAR.value:    ScalarMessage,
}

_INBOUND_REGISTRY: dict[str, type] = {
    MsgType.SEVERITY.value:       InboundSeverityMessage,
    MsgType.INBOUND_SCALAR.value: InboundScalarMessage,
}

# Union of all message types for type hints
AnyOutboundMessage = SchemaMessage | TableRowMessage | ScalarMessage
AnyInboundMessage  = InboundSeverityMessage | InboundScalarMessage
AnyMessage         = AnyOutboundMessage | AnyInboundMessage


def deserialize_outbound(d: dict) -> AnyOutboundMessage:
    """
    Deserialize a dict (decoded from msgpack) into a typed outbound message.
    Raises KeyError if msg_type is unknown.
    """
    msg_type = d.get("msg_type")
    cls = _OUTBOUND_REGISTRY.get(msg_type)
    if cls is None:
        raise KeyError(f"Unknown outbound msg_type: {msg_type!r}")
    return cls.from_dict(d)


def deserialize_inbound(d: dict) -> AnyInboundMessage:
    """
    Deserialize a dict (decoded from msgpack) into a typed inbound message.
    Raises KeyError if msg_type is unknown.
    """
    msg_type = d.get("msg_type")
    cls = _INBOUND_REGISTRY.get(msg_type)
    if cls is None:
        raise KeyError(f"Unknown inbound msg_type: {msg_type!r}")
    return cls.from_dict(d)
