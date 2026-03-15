// SimStream.h
//
// SimStream owns the ZMQ context, PUB and PULL sockets, the outbound row
// buffer, and the flush / poll logic for one simulation instance.
//
// One SimStream instance is created at simulation start and shared across
// all DPI function calls via a static pointer (see dpi_exports.cpp).
//
// Thread safety: SimStream is NOT thread-safe.  All calls must come from
// the simulator's DPI thread.  ZMQ sockets must not be shared across threads.

#pragma once

#include "MsgPackBuilder.h"
#include "SimStreamConfig.h"

#include <cstdint>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <zmq.hpp>

namespace simstream {

// -----------------------------------------------------------------------
// Registered table metadata
// -----------------------------------------------------------------------

struct TableMeta {
    uint32_t                 table_id;
    std::string              table_name;
    std::vector<ColumnDef>   columns;
};

// -----------------------------------------------------------------------
// Inbound message (Python → SV) decoded from msgpack
// -----------------------------------------------------------------------

enum class InboundMsgType { SEVERITY, SCALAR, UNKNOWN };

struct InboundMessage {
    InboundMsgType type = InboundMsgType::UNKNOWN;

    // For SEVERITY
    std::string severity;  // "info" | "warning" | "error" | "fatal"
    std::string id;
    std::string message;

    // For SCALAR
    std::string scalar_name;
    RowValue    scalar_value;
};

// -----------------------------------------------------------------------
// SimStream
// -----------------------------------------------------------------------

class SimStream {
public:
    explicit SimStream(const SimStreamConfig& cfg)
        : cfg_(cfg)
        , ctx_(1)   // 1 I/O thread
        , pub_socket_(ctx_, zmq::socket_type::pub)
        , pull_socket_(ctx_, zmq::socket_type::pull)
    {
        // Configure PUB socket
        pub_socket_.set(zmq::sockopt::sndhwm, cfg_.pub_sndhwm);
        pub_socket_.set(zmq::sockopt::linger, cfg_.linger_ms);
        pub_socket_.bind(cfg_.pub_endpoint);

        // Configure PULL socket (non-blocking recv)
        pull_socket_.set(zmq::sockopt::linger, cfg_.linger_ms);
        pull_socket_.set(zmq::sockopt::rcvtimeo, 0);  // non-blocking
        pull_socket_.connect(cfg_.pull_endpoint);
    }

    ~SimStream() {
        flush();  // drain buffer before destructor closes sockets
    }

    // -------------------------------------------------------------------
    // Schema registration
    // Must be called once per table before any row data.
    // -------------------------------------------------------------------
    void define_table(
        uint32_t                     table_id,
        const std::string&           table_name,
        const std::vector<ColumnDef>& columns)
    {
        if (tables_.count(table_id)) {
            return;  // already defined; ignore duplicate registration
        }
        TableMeta meta;
        meta.table_id   = table_id;
        meta.table_name = table_name;
        meta.columns    = columns;
        tables_[table_id] = meta;

        // Send schema message immediately — not buffered
        auto payload = builder_.build_schema(
            cfg_.sim_id, table_id, table_name, columns
        );
        send_frame(MsgPackBuilder::make_topic(cfg_.sim_id, "schema"), payload);
    }

    // -------------------------------------------------------------------
    // Row building
    //
    // Workflow per row:
    //   row_begin(table_id)
    //   row_add_*(column_name, value)  — one call per non-timestamp column
    //   row_commit(timestamp_ns)       — timestamps and enqueues the row
    // -------------------------------------------------------------------

    void row_begin(uint32_t table_id) {
        if (!tables_.count(table_id)) {
            throw std::runtime_error(
                "SimStream::row_begin: unknown table_id " + std::to_string(table_id)
            );
        }
        pending_table_id_ = table_id;
        pending_values_.clear();
    }

    void row_add_int(const std::string& col, int64_t val) {
        pending_values_.emplace_back(col, RowValue::from_int(val));
    }

    void row_add_uint(const std::string& col, uint64_t val) {
        pending_values_.emplace_back(col, RowValue::from_uint(val));
    }

    void row_add_real(const std::string& col, double val) {
        pending_values_.emplace_back(col, RowValue::from_real(val));
    }

    void row_add_string(const std::string& col, const std::string& val) {
        pending_values_.emplace_back(col, RowValue::from_string(val));
    }

    void row_add_bool(const std::string& col, bool val) {
        pending_values_.emplace_back(col, RowValue::from_bool(val));
    }

    void row_commit(double timestamp_ns) {
        const TableMeta& meta = tables_.at(pending_table_id_);

        // Build column-ordered value vector matching the registered schema
        std::vector<RowValue> ordered(meta.columns.size());
        for (const auto& [col_name, val] : pending_values_) {
            bool found = false;
            for (size_t i = 0; i < meta.columns.size(); ++i) {
                if (meta.columns[i].name == col_name) {
                    ordered[i] = val;
                    found = true;
                    break;
                }
            }
            if (!found) {
                throw std::runtime_error(
                    "SimStream::row_commit: unknown column '" + col_name +
                    "' for table '" + meta.table_name + "'"
                );
            }
        }

        row_buffer_[pending_table_id_].emplace_back(timestamp_ns, std::move(ordered));

        // Flush if buffer depth reached for this table
        if (row_buffer_[pending_table_id_].size() >= cfg_.buffer_depth) {
            flush_table(pending_table_id_);
        }

        pending_values_.clear();
    }

    // -------------------------------------------------------------------
    // Scalar send (outbound, SV → Python)
    // Not buffered — sent immediately.
    // -------------------------------------------------------------------
    void scalar_send(
        const std::string& name,
        const RowValue&    value,
        double             timestamp_ns)
    {
        auto payload = builder_.build_scalar(cfg_.sim_id, name, value, timestamp_ns);
        send_frame(MsgPackBuilder::make_topic(cfg_.sim_id, "scalar"), payload);
    }

    // -------------------------------------------------------------------
    // Flush — send all buffered rows now
    // Called explicitly (dpi_flush) and automatically on buffer full or poll.
    // -------------------------------------------------------------------
    void flush() {
        for (auto& [tid, _] : row_buffer_) {
            flush_table(tid);
        }
    }

    // -------------------------------------------------------------------
    // Poll inbound (Python → SV)
    // Non-blocking.  Returns false if nothing was received.
    // Also flushes outbound buffer as a combined service routine.
    // Should be called every N simulation cycles.
    // -------------------------------------------------------------------
    bool poll(InboundMessage& out) {
        flush();  // flush outbound on every poll tick

        zmq::message_t msg;
        auto result = pull_socket_.recv(msg, zmq::recv_flags::dontwait);
        if (!result) {
            return false;  // no message waiting
        }

        // Decode msgpack
        const auto* data = static_cast<const uint8_t*>(msg.data());
        try {
            auto oh = msgpack::unpack(
                reinterpret_cast<const char*>(data), msg.size()
            );
            const auto& obj = oh.get();
            decode_inbound(obj, out);
            return true;
        } catch (const std::exception& e) {
            // Malformed message — log and discard
            (void)e;
            return false;
        }
    }

    // -------------------------------------------------------------------
    // Accessors
    // -------------------------------------------------------------------
    const SimStreamConfig& config() const { return cfg_; }

private:
    // -------------------------------------------------------------------
    // Internal: flush one table's buffered rows
    // -------------------------------------------------------------------
    void flush_table(uint32_t table_id) {
        auto it = row_buffer_.find(table_id);
        if (it == row_buffer_.end() || it->second.empty()) return;

        const TableMeta& meta = tables_.at(table_id);
        auto payload = builder_.build_table_rows(
            cfg_.sim_id, table_id, meta.columns, it->second
        );
        send_frame(MsgPackBuilder::make_topic(cfg_.sim_id, "table"), payload);
        it->second.clear();
    }

    // -------------------------------------------------------------------
    // Internal: send a two-frame ZMQ message [topic, payload]
    // -------------------------------------------------------------------
    void send_frame(
        const std::string&         topic,
        const std::vector<uint8_t>& payload)
    {
        zmq::message_t topic_frame(topic.data(), topic.size());
        zmq::message_t data_frame(payload.data(), payload.size());
        pub_socket_.send(topic_frame, zmq::send_flags::sndmore);
        pub_socket_.send(data_frame,  zmq::send_flags::none);
    }

    // -------------------------------------------------------------------
    // Internal: decode an inbound msgpack object into InboundMessage
    // -------------------------------------------------------------------
    void decode_inbound(const msgpack::object& obj, InboundMessage& out) {
        if (obj.type != msgpack::type::MAP) return;

        std::unordered_map<std::string, msgpack::object> map;
        obj.convert(map);

        auto msg_type_it = map.find("msg_type");
        if (msg_type_it == map.end()) return;
        const std::string msg_type = msg_type_it->second.as<std::string>();

        if (msg_type == "severity") {
            out.type     = InboundMsgType::SEVERITY;
            out.severity = map.at("severity").as<std::string>();
            out.id       = map.at("id").as<std::string>();
            out.message  = map.at("message").as<std::string>();

        } else if (msg_type == "inbound_scalar") {
            out.type        = InboundMsgType::SCALAR;
            out.scalar_name = map.at("name").as<std::string>();
            const std::string ctype = map.at("col_type").as<std::string>();
            const auto& val_obj = map.at("value");
            if      (ctype == "int")    out.scalar_value = RowValue::from_int(val_obj.as<int64_t>());
            else if (ctype == "uint")   out.scalar_value = RowValue::from_uint(val_obj.as<uint64_t>());
            else if (ctype == "real")   out.scalar_value = RowValue::from_real(val_obj.as<double>());
            else if (ctype == "bool")   out.scalar_value = RowValue::from_bool(val_obj.as<bool>());
            else                        out.scalar_value = RowValue::from_string(val_obj.as<std::string>());
        } else {
            out.type = InboundMsgType::UNKNOWN;
        }
    }

    // -------------------------------------------------------------------
    // Members
    // -------------------------------------------------------------------
    SimStreamConfig cfg_;
    zmq::context_t  ctx_;
    zmq::socket_t   pub_socket_;
    zmq::socket_t   pull_socket_;
    MsgPackBuilder  builder_;

    // Registered tables: table_id → TableMeta
    std::unordered_map<uint32_t, TableMeta> tables_;

    // Outbound row buffers: table_id → rows pending flush
    // Each row is (timestamp_ns, ordered column values)
    std::unordered_map<
        uint32_t,
        std::vector<std::pair<double, std::vector<RowValue>>>
    > row_buffer_;

    // State for the currently-being-built row
    uint32_t pending_table_id_ = 0;
    std::vector<std::pair<std::string, RowValue>> pending_values_;
};

} // namespace simstream
