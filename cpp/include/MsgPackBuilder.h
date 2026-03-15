// MsgPackBuilder.h
//
// Builds msgpack-encoded messages for all simstream message types.
//
// All messages are encoded as msgpack maps (key-value dicts) so they are
// self-describing and can be decoded by Python's msgpack library without a
// separate schema negotiation step.
//
// The "msg_type" key is always present and matches the Python MsgType enum
// string values:  "schema", "table_row", "scalar", etc.
//
// Dependencies: msgpack-c  (header-only, C++17)

#pragma once

#include <cstdint>
#include <string>
#include <vector>
#include <stdexcept>

#include <msgpack.hpp>

namespace simstream {

// -----------------------------------------------------------------------
// Column type tags — must match Python ColType enum string values
// -----------------------------------------------------------------------

enum class ColType : uint8_t {
    INT    = 0,
    UINT   = 1,
    REAL   = 2,
    STRING = 3,
    BOOL   = 4,
};

inline const char* col_type_str(ColType t) {
    switch (t) {
        case ColType::INT:    return "int";
        case ColType::UINT:   return "uint";
        case ColType::REAL:   return "real";
        case ColType::STRING: return "string";
        case ColType::BOOL:   return "bool";
        default:              return "string";
    }
}

// -----------------------------------------------------------------------
// ColumnDef
// -----------------------------------------------------------------------

struct ColumnDef {
    std::string name;
    ColType     col_type;
};

// -----------------------------------------------------------------------
// A single row value — a tagged union for the supported column types
// -----------------------------------------------------------------------

struct RowValue {
    ColType type;
    union {
        int64_t  as_int;
        uint64_t as_uint;
        double   as_real;
        bool     as_bool;
    };
    std::string as_string;  // outside union because it has a constructor

    static RowValue from_int(int64_t v)       { RowValue r; r.type = ColType::INT;    r.as_int  = v; return r; }
    static RowValue from_uint(uint64_t v)     { RowValue r; r.type = ColType::UINT;   r.as_uint = v; return r; }
    static RowValue from_real(double v)       { RowValue r; r.type = ColType::REAL;   r.as_real = v; return r; }
    static RowValue from_bool(bool v)         { RowValue r; r.type = ColType::BOOL;   r.as_bool = v; return r; }
    static RowValue from_string(std::string v){ RowValue r; r.type = ColType::STRING; r.as_string = std::move(v); return r; }
};

// -----------------------------------------------------------------------
// MsgPackBuilder
// -----------------------------------------------------------------------

class MsgPackBuilder {
public:
    MsgPackBuilder() = default;

    // -------------------------------------------------------------------
    // Schema message
    //
    // Encodes:
    //   { "msg_type": "schema",
    //     "sim_id": <sim_id>,
    //     "table_id": <id>,
    //     "table_name": <name>,
    //     "columns": [ {"name": <n>, "col_type": <t>}, ... ] }
    // -------------------------------------------------------------------
    std::vector<uint8_t> build_schema(
        const std::string&           sim_id,
        uint32_t                     table_id,
        const std::string&           table_name,
        const std::vector<ColumnDef>& columns)
    {
        msgpack::sbuffer buf;
        msgpack::packer<msgpack::sbuffer> pk(buf);

        pk.pack_map(5);
        pack_kv(pk, "msg_type",   std::string("schema"));
        pack_kv(pk, "sim_id",     sim_id);
        pack_kv(pk, "table_id",   table_id);
        pack_kv(pk, "table_name", table_name);

        // columns array
        pk.pack(std::string("columns"));
        pk.pack_array(static_cast<uint32_t>(columns.size()));
        for (const auto& col : columns) {
            pk.pack_map(2);
            pack_kv(pk, "name",     col.name);
            pack_kv(pk, "col_type", std::string(col_type_str(col.col_type)));
        }

        return to_bytes(buf);
    }

    // -------------------------------------------------------------------
    // Table row batch message
    //
    // Encodes:
    //   { "msg_type": "table_row",
    //     "sim_id": <sim_id>,
    //     "table_id": <id>,
    //     "rows": [ { "timestamp": <ns>, col: val, ... }, ... ] }
    //
    // rows is a vector of vectors; each inner vector is parallel to the
    // table's column list, plus a leading timestamp entry.
    // -------------------------------------------------------------------
    std::vector<uint8_t> build_table_rows(
        const std::string&                        sim_id,
        uint32_t                                  table_id,
        const std::vector<ColumnDef>&             columns,
        const std::vector<std::pair<double, std::vector<RowValue>>>& rows)
        // rows: vector of (timestamp_ns, column_values)
    {
        msgpack::sbuffer buf;
        msgpack::packer<msgpack::sbuffer> pk(buf);

        pk.pack_map(4);
        pack_kv(pk, "msg_type", std::string("table_row"));
        pack_kv(pk, "sim_id",   sim_id);
        pack_kv(pk, "table_id", table_id);

        pk.pack(std::string("rows"));
        pk.pack_array(static_cast<uint32_t>(rows.size()));

        for (const auto& [ts, values] : rows) {
            if (values.size() != columns.size()) {
                throw std::runtime_error(
                    "MsgPackBuilder: row value count does not match column count"
                );
            }
            // Each row is a map with timestamp + one entry per column
            pk.pack_map(static_cast<uint32_t>(1 + columns.size()));
            pack_kv(pk, "timestamp", ts);
            for (size_t i = 0; i < columns.size(); ++i) {
                pk.pack(columns[i].name);
                pack_value(pk, values[i]);
            }
        }

        return to_bytes(buf);
    }

    // -------------------------------------------------------------------
    // Scalar message (outbound: SV → Python)
    //
    // Encodes:
    //   { "msg_type": "scalar",
    //     "sim_id": <sim_id>,
    //     "name": <name>,
    //     "value": <value>,
    //     "col_type": <type_str>,
    //     "timestamp_ns": <ns> }
    // -------------------------------------------------------------------
    std::vector<uint8_t> build_scalar(
        const std::string& sim_id,
        const std::string& name,
        const RowValue&    value,
        double             timestamp_ns)
    {
        msgpack::sbuffer buf;
        msgpack::packer<msgpack::sbuffer> pk(buf);

        pk.pack_map(6);
        pack_kv(pk, "msg_type",     std::string("scalar"));
        pack_kv(pk, "sim_id",       sim_id);
        pack_kv(pk, "name",         name);
        pk.pack(std::string("value"));
        pack_value(pk, value);
        pack_kv(pk, "col_type",     std::string(col_type_str(value.type)));
        pack_kv(pk, "timestamp_ns", timestamp_ns);

        return to_bytes(buf);
    }

    // -------------------------------------------------------------------
    // ZMQ framing helper
    // Prepends the topic prefix so ZMQ SUB sockets can filter by sim_id.
    // Topic format: "<sim_id>.<subtopic>"  e.g. "dut.table" or "dut.scalar"
    // -------------------------------------------------------------------
    static std::string make_topic(const std::string& sim_id, const std::string& subtopic) {
        return sim_id + "." + subtopic;
    }

private:
    // Pack a string key + value of various types
    template<typename P>
    static void pack_kv(P& pk, const std::string& key, const std::string& val) {
        pk.pack(key); pk.pack(val);
    }
    template<typename P>
    static void pack_kv(P& pk, const std::string& key, uint32_t val) {
        pk.pack(key); pk.pack(val);
    }
    template<typename P>
    static void pack_kv(P& pk, const std::string& key, double val) {
        pk.pack(key); pk.pack(val);
    }

    template<typename P>
    static void pack_value(P& pk, const RowValue& v) {
        switch (v.type) {
            case ColType::INT:    pk.pack(v.as_int);    break;
            case ColType::UINT:   pk.pack(v.as_uint);   break;
            case ColType::REAL:   pk.pack(v.as_real);   break;
            case ColType::BOOL:   pk.pack(v.as_bool);   break;
            case ColType::STRING: pk.pack(v.as_string); break;
        }
    }

    static std::vector<uint8_t> to_bytes(const msgpack::sbuffer& buf) {
        const auto* data = reinterpret_cast<const uint8_t*>(buf.data());
        return std::vector<uint8_t>(data, data + buf.size());
    }
};

} // namespace simstream
