// tb_minimal.sv
//
// Simple non‑UVM testbench that exercises the DPI layer and mimics
// the Python mock publisher.  This file can be compiled with iverilog or verilator without any external RTL dependencies.
//
// Usage example (Verilator): see README.md for commands
//
// The testbench generates two tables (perf_counters and bus_events),
// streams a latency spike at cycle 50, and then exits.  Run `example_consumer.py`
// at the same time to see the Python stack process the real sim data.

`timescale 1ns/1ps
`include "dpi_pkg.sv"    // bring in package definition for Verilator
import dpi_pkg::*;

module tb_minimal;

    // simple clock for timing, not necessary but gives a 1‑ns cadence
    logic clk = 0;
    //always #0.5 clk = ~clk;

    // return timestamp in ns (timescale is 1ns)
    function real ts_ns();
        return 0; //$realtime;
    endfunction

    initial begin
        string col_names[];
        string col_types[];
        real latency;
        int throughput;
        // initialise stream (match the endpoints used by example_consumer)
        dpi_stream_init("dut", "tcp://*:5555", "tcp://localhost:5560", 0, 0);
        dpi_define_table(1, "perf_counters", col_names.size(), col_names, col_types);

        // bus_events schema
        col_names = '{"event_id", "event_name"};
        col_types = '{"int",      "string"};
        dpi_define_table(2, "bus_events", col_names.size(), col_names, col_types);

        // run for a fixed number of cycles, producing rows every cycle
        for (int cycle = 0; cycle < 200; cycle++) begin
            @(posedge clk);
            //latency = (cycle == 50) ? 50.0 : 1.0 + ($urandom % 11) * 0.1;
            //throughput = 800 + ($urandom % 401);

            dpi_row_begin(1);
            dpi_row_add_real("latency", latency);
            dpi_row_add_uint("throughput", longint'(throughput));
            dpi_row_add_bool("active", 1'b1);
            dpi_row_commit(ts_ns());

            if (cycle % 5 == 0) begin
                dpi_row_begin(2);
                dpi_row_add_int("event_id", longint'(cycle));
                dpi_row_add_string("event_name", $sformatf("BUS_OP_%0d", cycle%8));
                dpi_row_commit(ts_ns());
            end

            if (cycle % 10 == 0) begin
                dpi_scalar_send_real("sim_progress", ts_ns(), ts_ns());
            end
        end

        // flush remaining data and shutdown
        dpi_flush();
        dpi_stream_close();
        //#100; // allow zmq to drain (timescale 1ns)
        $finish;
    end

endmodule : tb_minimal
