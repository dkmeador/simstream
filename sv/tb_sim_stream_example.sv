// tb_sim_stream_example.sv
//
// Self-contained testbench snippet showing how to wire sim_stream_agent
// into a UVM environment and use the DPI functions to stream table data
// and receive inbound scalars.
//
// This is a compilable example — it does not require a real DUT.
// It generates synthetic perf_counters and bus_events data for N_CYCLES
// then shuts down cleanly.
//
// Compile command (example, VCS):
//   vcs -sverilog -ntb_opts uvm-1.2                     \
//       -f filelist.f                                    \
//       +incdir+$UVM_HOME/src                            \
//       tb_sim_stream_example.sv                         \
//       -LDFLAGS "-L/path/to/simstream/lib -lsimstream_dpi -lzmq" \
//       +sim_stream_id=dut                               \
//       +sim_stream_pub="tcp://*:5555"                   \
//       +sim_stream_pull="tcp://localhost:5560"
//
// filelist.f should contain:
//   $UVM_HOME/src/uvm_pkg.sv
//   /path/to/simstream/sv/dpi_pkg.sv
//   /path/to/simstream/sv/sim_stream_agent.sv

`timescale 1ns/1ps

import uvm_pkg::*;
`include "uvm_macros.svh"

import dpi_pkg::*;

// ---------------------------------------------------------------------------
// Parameters
// ---------------------------------------------------------------------------

localparam int    N_CYCLES       = 2000;
localparam int    TABLE_PERF     = 1;
localparam int    TABLE_BUS      = 2;
localparam int    POLL_N         = 100;     // poll every 100 cycles
localparam real   CLK_PERIOD_NS  = 1.0;     // 1 ns clock → 1 GHz

// ---------------------------------------------------------------------------
// Clock
// ---------------------------------------------------------------------------

logic clk = 0;
always #(CLK_PERIOD_NS / 2) clk = ~clk;

// ---------------------------------------------------------------------------
// Timestamp helper
// Returns $realtime cast to nanoseconds as a real.
// The SV side is responsible for providing timestamps in nanoseconds.
// ---------------------------------------------------------------------------

function automatic real ts_ns();
    return $realtime;   // timescale is 1ns/1ps so $realtime is already in ns
endfunction

// ---------------------------------------------------------------------------
// Example UVM test — instantiates the env which holds the stream agent
// ---------------------------------------------------------------------------

class sim_stream_env extends uvm_env;
    `uvm_component_utils(sim_stream_env)

    sim_stream_agent stream_agent;

    function new(string name, uvm_component parent);
        super.new(name, parent);
    endfunction

    virtual function void build_phase(uvm_phase phase);
        super.build_phase(phase);
        stream_agent = sim_stream_agent::type_id::create("stream_agent", this);
        // Configuration is picked up from plusargs inside sim_stream_agent.
        // Alternatively set explicitly here:
        //   uvm_config_db#(string)::set(this, "stream_agent", "sim_id",   "dut");
        //   uvm_config_db#(string)::set(this, "stream_agent", "pub_ep",   "tcp://*:5555");
        //   uvm_config_db#(string)::set(this, "stream_agent", "pull_ep",  "tcp://localhost:5560");
        //   uvm_config_db#(int)::set(this,    "stream_agent", "poll_n",   POLL_N);
    endfunction

endclass : sim_stream_env


class sim_stream_test extends uvm_test;
    `uvm_component_utils(sim_stream_test)

    sim_stream_env env;

    function new(string name, uvm_component parent);
        super.new(name, parent);
    endfunction

    virtual function void build_phase(uvm_phase phase);
        super.build_phase(phase);
        env = sim_stream_env::type_id::create("env", this);
    endfunction

    virtual task run_phase(uvm_phase phase);
        phase.raise_objection(this);

        // -----------------------------------------------------------
        // 1. Define table schemas
        //    Must happen after build_phase (stream is initialised there)
        //    but before any row data is sent.
        // -----------------------------------------------------------
        begin
            string col_names[];
            string col_types[];

            // perf_counters: latency (real), throughput (uint), active (bool)
            col_names = '{"latency", "throughput", "active"};
            col_types = '{"real",    "uint",        "bool"};
            dpi_define_table(TABLE_PERF, "perf_counters",
                             col_names.size(), col_names, col_types);

            // bus_events: event_id (int), event_name (string)
            col_names = '{"event_id", "event_name"};
            col_types = '{"int",      "string"};
            dpi_define_table(TABLE_BUS, "bus_events",
                             col_names.size(), col_names, col_types);

            `uvm_info("TB", "Table schemas registered", UVM_MEDIUM)
        end

        // -----------------------------------------------------------
        // 2. Run for N_CYCLES, sending data on every cycle
        // -----------------------------------------------------------
        begin
            int    cycle;
            real   latency;
            int    throughput;
            int    event_id;
            string event_name;

            // Variables for inbound scalar handling
            sim_stream_scalar_t scalar_msg;

            for (cycle = 0; cycle < N_CYCLES; cycle++) begin
                @(posedge clk);

                // -------------------------------------------------------
                // Build and commit a perf_counters row
                // -------------------------------------------------------
                // Synthesise a latency spike at cycle 500 to trigger the
                // Python LatencyCheck (mirrors the mock publisher spike)
                latency    = (cycle >= 495 && cycle <= 510) ? 50.0 : 1.0 + $urandom_range(0, 10) * 0.01;
                throughput = 800 + $urandom_range(0, 400);

                dpi_row_begin(TABLE_PERF);
                dpi_row_add_real  ("latency",    latency);
                dpi_row_add_uint  ("throughput", longint'(throughput));
                dpi_row_add_bool  ("active",     1'b1);
                dpi_row_commit    (ts_ns());

                // -------------------------------------------------------
                // Send a bus_event every 5 cycles
                // -------------------------------------------------------
                if (cycle % 5 == 0) begin
                    event_id   = cycle;
                    event_name = $sformatf("BUS_OP_%0d", cycle % 8);
                    dpi_row_begin(TABLE_BUS);
                    dpi_row_add_int   ("event_id",   longint'(event_id));
                    dpi_row_add_string("event_name", event_name);
                    dpi_row_commit    (ts_ns());
                end

                // -------------------------------------------------------
                // Stream a scalar every 10 cycles
                // -------------------------------------------------------
                if (cycle % 10 == 0) begin
                    dpi_scalar_send_real("sim_progress", ts_ns(), ts_ns());
                end

                // -------------------------------------------------------
                // Poll inbound messages every POLL_N cycles
                // The stream agent's run_phase also polls, but we show
                // here how to also poll directly and consume scalars
                // from the mailbox.
                // -------------------------------------------------------
                if (cycle % POLL_N == 0) begin
                    // The agent's run_phase handles severity dispatch.
                    // Here we additionally drain scalars from the mailbox.
                    while (env.stream_agent.scalar_mbox.try_get(scalar_msg)) begin
                        `uvm_info("TB",
                            $sformatf("Scalar received: %s = %0f (%s) [int=%0d str=%s]",
                                scalar_msg.name,
                                scalar_msg.real_val,
                                scalar_msg.col_type,
                                scalar_msg.int_val,
                                scalar_msg.str_val),
                            UVM_HIGH)

                        // Example: use a received threshold scalar to
                        // adjust runtime behaviour
                        if (scalar_msg.name == "latency_threshold") begin
                            `uvm_info("TB",
                                $sformatf("Latency threshold updated to %.2f ns",
                                          scalar_msg.real_val),
                                UVM_MEDIUM)
                            // Store to a variable and use in DUT stimulus, etc.
                        end
                    end
                end

            end // for cycle
        end

        // -----------------------------------------------------------
        // 3. Flush remaining buffered rows before end of test
        // -----------------------------------------------------------
        dpi_flush();
        `uvm_info("TB", "Final flush complete", UVM_MEDIUM)

        // Small delay to let ZMQ drain
        #100ns;

        phase.drop_objection(this);
    endtask

endclass : sim_stream_test


// ---------------------------------------------------------------------------
// Top-level module
// ---------------------------------------------------------------------------

module tb_sim_stream_example;

    initial begin
        // UVM factory / run
        uvm_config_db#(virtual interface)::set(null, "*", "vif", null);
        run_test("sim_stream_test");
    end

endmodule : tb_sim_stream_example
