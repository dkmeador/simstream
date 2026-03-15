"""
simstream — Python side of the SimStream simulation telemetry and control bus.
"""

from .check_context import CheckContext
from .garbage_collector import GarbageCollector
from .log_manager import LogFormat, LogManager
from .message_router import MessageRouter
from .messages import (
    AnyInboundMessage,
    AnyMessage,
    AnyOutboundMessage,
    ColType,
    ColumnDef,
    InboundScalarMessage,
    InboundSeverityMessage,
    MsgType,
    ScalarMessage,
    SchemaMessage,
    Severity,
    TableRowMessage,
    deserialize_inbound,
    deserialize_outbound,
)
from .receiver_thread import ReceiverThread
from .sender_thread import SenderThread
from .sim_bus import SimBus, SimConfig
from .sim_check import SimCheck
from .sim_controller import SimController
from .table_store import TableStore
from .waiter_registry import WaiterRegistry

__all__ = [
    # Top-level
    "SimBus",
    "SimConfig",
    # Check framework
    "SimCheck",
    "CheckContext",
    # Data layer
    "TableStore",
    "WaiterRegistry",
    "GarbageCollector",
    # I/O
    "LogManager",
    "LogFormat",
    "MessageRouter",
    "ReceiverThread",
    "SenderThread",
    "SimController",
    # Messages
    "MsgType",
    "ColType",
    "Severity",
    "ColumnDef",
    "SchemaMessage",
    "TableRowMessage",
    "ScalarMessage",
    "InboundSeverityMessage",
    "InboundScalarMessage",
    "AnyOutboundMessage",
    "AnyInboundMessage",
    "AnyMessage",
    "deserialize_outbound",
    "deserialize_inbound",
]
