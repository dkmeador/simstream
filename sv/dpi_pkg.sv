// dpi_pkg.sv
//
// DPI import declarations for the SimStream C++ library.
// Import this package in any SV file or UVM component that needs to
// interact with the stream.
//
// Compile alongside the shared library produced from dpi_exports.cpp.

package dpi_pkg;

    // -------------------------------------------------------------------
    // Initialisation / teardown
    // -------------------------------------------------------------------

    import "DPI-C" function void dpi_stream_init(
        input string sim_id,
        input string pub_endpoint,
        input string pull_endpoint,
        input int    buffer_depth,          // 0 = use default
        input int    poll_interval_cycles   // 0 = use default
    );

    import "DPI-C" function void dpi_stream_close();

    // -------------------------------------------------------------------
    // Table schema definition
    //
    // col_names and col_types are declared as open arrays.
    // SystemVerilog passes them as dynamic arrays; DPI exports receives
    // them as pointer + length (num_columns).
    //
    // Valid col_type strings: "int", "uint", "real", "bool", "string"
    // -------------------------------------------------------------------

    import "DPI-C" function void dpi_define_table(
        input int    table_id,
        input string table_name,
        input int    num_columns,
        input string col_names[],
        input string col_types[]
    );

    // -------------------------------------------------------------------
    // Row construction
    //
    // Call sequence per row:
    //   dpi_row_begin(table_id)
    //   dpi_row_add_*(column_name, value)   // once per non-timestamp column
    //   dpi_row_commit(timestamp_ns)        // enqueues or flushes
    // -------------------------------------------------------------------

    import "DPI-C" function void dpi_row_begin(input int table_id);

    import "DPI-C" function void dpi_row_add_int(
        input string col, input longint val
    );

    import "DPI-C" function void dpi_row_add_uint(
        input string col, input longint val   // longint used; caller sign-casts if needed
    );

    import "DPI-C" function void dpi_row_add_real(
        input string col, input real val
    );

    import "DPI-C" function void dpi_row_add_string(
        input string col, input string val
    );

    import "DPI-C" function void dpi_row_add_bool(
        input string col, input bit val
    );

    import "DPI-C" function void dpi_row_commit(input real timestamp_ns);

    // -------------------------------------------------------------------
    // Scalar send (SV → Python)
    // timestamp_ns should be $realtime cast to real with nanosecond units.
    // -------------------------------------------------------------------

    import "DPI-C" function void dpi_scalar_send_int(
        input string col, input longint val, input real timestamp_ns
    );

    import "DPI-C" function void dpi_scalar_send_real(
        input string col, input real val, input real timestamp_ns
    );

    import "DPI-C" function void dpi_scalar_send_string(
        input string col, input string val, input real timestamp_ns
    );

    import "DPI-C" function void dpi_scalar_send_bool(
        input string col, input bit val, input real timestamp_ns
    );

    // -------------------------------------------------------------------
    // Flush
    // Forces immediate transmission of all buffered rows.
    // Call at UVM phase boundaries or end-of-test.
    // -------------------------------------------------------------------

    import "DPI-C" function void dpi_flush();

    // -------------------------------------------------------------------
    // Inbound poll (Python → SV)
    //
    // Returns 1 if a message was received, 0 if nothing was waiting.
    // The sim_stream_agent calls this every N cycles and dispatches based
    // on msg_type.
    //
    // Output fields populated per msg_type:
    //   "severity"  → severity, id, message
    //   "scalar"    → scal_name, scal_type, and one of scal_int/scal_real/scal_str
    // -------------------------------------------------------------------

    import "DPI-C" function int dpi_poll(
        output string  msg_type,
        output string  severity,
        output string  id,
        output string  message,
        output string  scal_name,
        output string  scal_type,
        output longint scal_int,
        output real    scal_real,
        output string  scal_str
    );

endpackage : dpi_pkg
