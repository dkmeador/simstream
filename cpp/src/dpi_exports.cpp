// dpi_exports.cpp
//
// DPI-C wrapper functions exposing SimStream to SystemVerilog.
//
// One global SimStream instance is created by dpi_stream_init() and shared
// across all subsequent DPI calls.  This matches the typical UVM environment
// where a single sim_stream_agent initialises the stream once in its
// build_phase.
//
// All functions follow the DPI-C calling convention:
//   - Return type is void (errors surface via the SV poll/callback mechanism)
//   - String arguments use const char* (SV string → C string)
//   - Integer arguments use int / longint / bit as appropriate
//   - real arguments use double
//
// Include this file in your simulation compile alongside the SV DPI package.
// Link against: libzmq, libmsgpack (header-only), libsimstream

#include "SimStream.h"
#include "SimStreamConfig.h"

#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>

// Include the simulator's DPI header (svdpi.h) — provided by the sim vendor
#include "svdpi.h"

using namespace simstream;

// -----------------------------------------------------------------------
// Global SimStream instance
// -----------------------------------------------------------------------

static std::unique_ptr<SimStream> g_stream;

// -----------------------------------------------------------------------
// Helper: assert stream is initialised
// -----------------------------------------------------------------------
static SimStream& stream() {
    if (!g_stream) {
        throw std::runtime_error(
            "SimStream not initialised — call dpi_stream_init() first"
        );
    }
    return *g_stream;
}

// -----------------------------------------------------------------------
// Initialisation / teardown
// -----------------------------------------------------------------------

extern "C" void dpi_stream_init(
    const char* sim_id,
    const char* pub_endpoint,
    const char* pull_endpoint,
    int         buffer_depth,       // 0 = use default (256)
    int         poll_interval_cycles // 0 = use default (100)
) {
    SimStreamConfig cfg;
    cfg.sim_id        = sim_id       ? sim_id       : "";
    cfg.pub_endpoint  = pub_endpoint ? pub_endpoint : "";
    cfg.pull_endpoint = pull_endpoint ? pull_endpoint : "";
    if (buffer_depth > 0)
        cfg.buffer_depth = static_cast<uint32_t>(buffer_depth);
    if (poll_interval_cycles > 0)
        cfg.poll_interval_cycles = static_cast<uint32_t>(poll_interval_cycles);

    g_stream = std::make_unique<SimStream>(cfg);
}

extern "C" void dpi_stream_close() {
    if (g_stream) {
        g_stream->flush();
        g_stream.reset();
    }
}

// -----------------------------------------------------------------------
// Table schema definition
// -----------------------------------------------------------------------

extern "C" void dpi_define_table(
    int          table_id,
    const char*  table_name,
    // col_names and col_types are passed as packed arrays of strings from SV.
    // In DPI, an open array of string is passed as a pointer; we receive
    // the count separately.
    int          num_columns,
    const char** col_names,
    const char** col_types
) {
    std::vector<ColumnDef> cols;
    cols.reserve(static_cast<size_t>(num_columns));
    for (int i = 0; i < num_columns; ++i) {
        ColumnDef cd;
        cd.name = col_names[i] ? col_names[i] : "";
        const char* t = col_types[i] ? col_types[i] : "string";
        if      (strcmp(t, "int")    == 0) cd.col_type = ColType::INT;
        else if (strcmp(t, "uint")   == 0) cd.col_type = ColType::UINT;
        else if (strcmp(t, "real")   == 0) cd.col_type = ColType::REAL;
        else if (strcmp(t, "bool")   == 0) cd.col_type = ColType::BOOL;
        else                                cd.col_type = ColType::STRING;
        cols.push_back(cd);
    }
    stream().define_table(
        static_cast<uint32_t>(table_id),
        table_name ? table_name : "",
        cols
    );
}

// -----------------------------------------------------------------------
// Row construction
// -----------------------------------------------------------------------

extern "C" void dpi_row_begin(int table_id) {
    stream().row_begin(static_cast<uint32_t>(table_id));
}

extern "C" void dpi_row_add_int(const char* col, int64_t val) {
    stream().row_add_int(col ? col : "", val);
}

extern "C" void dpi_row_add_uint(const char* col, int64_t val) {
    // SV doesn't have unsigned longint in DPI; caller must cast as needed
    stream().row_add_uint(col ? col : "", static_cast<uint64_t>(val));
}

extern "C" void dpi_row_add_real(const char* col, double val) {
    stream().row_add_real(col ? col : "", val);
}

extern "C" void dpi_row_add_string(const char* col, const char* val) {
    stream().row_add_string(col ? col : "", val ? val : "");
}

extern "C" void dpi_row_add_bool(const char* col, int val) {
    stream().row_add_bool(col ? col : "", val != 0);
}

extern "C" void dpi_row_commit(double timestamp_ns) {
    stream().row_commit(timestamp_ns);
}

// -----------------------------------------------------------------------
// Scalar send (SV → Python)
// -----------------------------------------------------------------------

extern "C" void dpi_scalar_send_int(const char* name, int64_t val, double timestamp_ns) {
    stream().scalar_send(name ? name : "", RowValue::from_int(val), timestamp_ns);
}

extern "C" void dpi_scalar_send_real(const char* name, double val, double timestamp_ns) {
    stream().scalar_send(name ? name : "", RowValue::from_real(val), timestamp_ns);
}

extern "C" void dpi_scalar_send_string(const char* name, const char* val, double timestamp_ns) {
    stream().scalar_send(name ? name : "", RowValue::from_string(val ? val : ""), timestamp_ns);
}

extern "C" void dpi_scalar_send_bool(const char* name, int val, double timestamp_ns) {
    stream().scalar_send(name ? name : "", RowValue::from_bool(val != 0), timestamp_ns);
}

// -----------------------------------------------------------------------
// Flush
// -----------------------------------------------------------------------

extern "C" void dpi_flush() {
    stream().flush();
}

// -----------------------------------------------------------------------
// Inbound poll (Python → SV)
//
// Returns 1 if a message was received and the out-parameters are populated,
// 0 if no message was waiting.
//
// msg_type  : "severity" or "scalar" or "" (no message)
// severity  : "info" | "warning" | "error" | "fatal"  (if msg_type == severity)
// id        : UVM message ID
// message   : UVM message string
// scal_name : scalar name (if msg_type == scalar)
// scal_type : "int" | "uint" | "real" | "bool" | "string"
// scal_int  : integer value  (if scal_type is int/uint/bool)
// scal_real : real value     (if scal_type is real)
// scal_str  : string value   (if scal_type is string)
//
// The SV sim_stream_agent calls this every N cycles and dispatches based
// on msg_type.
// -----------------------------------------------------------------------

extern "C" int dpi_poll(
    /* output */ char*   msg_type,   // caller provides buffer
    /* output */ char*   severity,
    /* output */ char*   id,
    /* output */ char*   message,
    /* output */ char*   scal_name,
    /* output */ char*   scal_type,
    /* output */ int64_t* scal_int,
    /* output */ double*    scal_real,
    /* output */ char*      scal_str
) {
    InboundMessage inbound;
    if (!stream().poll(inbound)) {
        if (msg_type) msg_type[0] = '\0';
        return 0;
    }

    switch (inbound.type) {
        case InboundMsgType::SEVERITY:
            if (msg_type) strcpy(msg_type, "severity");
            if (severity) strcpy(severity, inbound.severity.c_str());
            if (id)       strcpy(id,       inbound.id.c_str());
            if (message)  strcpy(message,  inbound.message.c_str());
            break;

        case InboundMsgType::SCALAR: {
            if (msg_type)  strcpy(msg_type,  "scalar");
            if (scal_name) strcpy(scal_name, inbound.scalar_name.c_str());
            const RowValue& v = inbound.scalar_value;
            const char* type_str = col_type_str(v.type);
            if (scal_type) strcpy(scal_type, type_str);
            if (scal_int && (v.type == ColType::INT || v.type == ColType::UINT || v.type == ColType::BOOL))
                *scal_int = v.as_int;
            if (scal_real && v.type == ColType::REAL)
                *scal_real = v.as_real;
            if (scal_str && v.type == ColType::STRING)
                strcpy(scal_str, v.as_string.c_str());
            break;
        }

        default:
            if (msg_type) strcpy(msg_type, "unknown");
            break;
    }
    return 1;
}
