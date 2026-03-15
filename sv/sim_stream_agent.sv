// sim_stream_agent.sv
//
// UVM component that manages a SimStream connection for one simulation.
//
// Responsibilities:
//   - Initialises the DPI stream in build_phase using plusargs or explicit config
//   - Runs a forever poll loop in run_phase, calling dpi_poll() every N cycles
//   - Dispatches inbound severity messages to the appropriate UVM macro
//   - Exposes inbound scalar values via a mailbox that other components can read
//   - Calls dpi_flush() at start_of_simulation and end_of_elaboration phase
//     boundaries and at end_of_simulation
//
// Usage in your testbench env:
//
//   sim_stream_agent stream_agent;
//
//   function void build_phase(uvm_phase phase);
//     stream_agent = sim_stream_agent::type_id::create("stream_agent", this);
//     // configure via uvm_config_db or plusargs (see below)
//   endfunction
//
// Configuration via uvm_config_db (set before build_phase):
//   uvm_config_db#(string)::set(this, "stream_agent", "sim_id",    "dut");
//   uvm_config_db#(string)::set(this, "stream_agent", "pub_ep",    "tcp://*:5555");
//   uvm_config_db#(string)::set(this, "stream_agent", "pull_ep",   "tcp://localhost:5560");
//   uvm_config_db#(int)::set(this,    "stream_agent", "buf_depth", 256);
//   uvm_config_db#(int)::set(this,    "stream_agent", "poll_n",    100);
//
// OR via plusargs (lower precedence than config_db):
//   +sim_stream_id=dut
//   +sim_stream_pub=tcp://*:5555
//   +sim_stream_pull=tcp://localhost:5560
//   +sim_stream_buf=256
//   +sim_stream_poll=100

`ifndef SIM_STREAM_AGENT_SV
`define SIM_STREAM_AGENT_SV

import uvm_pkg::*;
`include "uvm_macros.svh"

import dpi_pkg::*;

// Typedef for the scalar mailbox so other components can receive scalars
typedef struct {
    string name;
    string col_type;
    longint int_val;
    real    real_val;
    string  str_val;
} sim_stream_scalar_t;

class sim_stream_agent extends uvm_component;

    `uvm_component_utils(sim_stream_agent)

    // -------------------------------------------------------------------
    // Configuration fields (set via uvm_config_db before build_phase)
    // -------------------------------------------------------------------
    string sim_id       = "dut";
    string pub_ep       = "tcp://*:5555";
    string pull_ep      = "tcp://localhost:5560";
    int    buf_depth    = 256;
    int    poll_n       = 100;     // poll every N simulation cycles

    // Mailbox for inbound scalars — other components can get() from this
    mailbox #(sim_stream_scalar_t) scalar_mbox;

    // -------------------------------------------------------------------
    // Constructor
    // -------------------------------------------------------------------
    function new(string name, uvm_component parent);
        super.new(name, parent);
        scalar_mbox = new(64);  // non-blocking; up to 64 buffered scalars
    endfunction

    // -------------------------------------------------------------------
    // build_phase — read config and initialise the DPI stream
    // -------------------------------------------------------------------
    virtual function void build_phase(uvm_phase phase);
        super.build_phase(phase);

        // uvm_config_db has higher precedence than plusargs
        void'(uvm_config_db#(string)::get(this, "", "sim_id",    sim_id));
        void'(uvm_config_db#(string)::get(this, "", "pub_ep",    pub_ep));
        void'(uvm_config_db#(string)::get(this, "", "pull_ep",   pull_ep));
        void'(uvm_config_db#(int)::get(this,    "", "buf_depth", buf_depth));
        void'(uvm_config_db#(int)::get(this,    "", "poll_n",    poll_n));

        // Fall back to plusargs if config_db values were not set
        if ($test$plusargs("sim_stream_id"))   $value$plusargs("sim_stream_id=%s",   sim_id);
        if ($test$plusargs("sim_stream_pub"))  $value$plusargs("sim_stream_pub=%s",  pub_ep);
        if ($test$plusargs("sim_stream_pull")) $value$plusargs("sim_stream_pull=%s", pull_ep);
        if ($test$plusargs("sim_stream_buf"))  $value$plusargs("sim_stream_buf=%0d", buf_depth);
        if ($test$plusargs("sim_stream_poll")) $value$plusargs("sim_stream_poll=%0d", poll_n);

        `uvm_info(get_type_name(),
            $sformatf("Initialising stream: sim_id=%s pub=%s pull=%s buf=%0d poll_n=%0d",
                sim_id, pub_ep, pull_ep, buf_depth, poll_n),
            UVM_MEDIUM)

        dpi_stream_init(sim_id, pub_ep, pull_ep, buf_depth, poll_n);
    endfunction

    // -------------------------------------------------------------------
    // start_of_simulation_phase — flush (sends any pending schema messages)
    // -------------------------------------------------------------------
    virtual function void start_of_simulation_phase(uvm_phase phase);
        dpi_flush();
    endfunction

    // -------------------------------------------------------------------
    // run_phase — poll loop
    // -------------------------------------------------------------------
    virtual task run_phase(uvm_phase phase);
        string msg_type, severity, uvm_id, message;
        string scal_name, scal_type, scal_str;
        longint scal_int;
        real    scal_real;
        int     got;
        int     cycle_count;

        cycle_count = 0;

        forever begin
            // Wait N clock cycles before polling
            // Use @(posedge clk) if you want cycle-accurate.
            // Using #1 time unit here for portability; replace with your clock.
            repeat(poll_n) @(nestedge);  // placeholder — see note below

            got = dpi_poll(
                msg_type, severity, uvm_id, message,
                scal_name, scal_type, scal_int, scal_real, scal_str
            );

            if (got) begin
                case (msg_type)
                    "severity": dispatch_severity(severity, uvm_id, message);
                    "scalar":   dispatch_scalar(scal_name, scal_type,
                                                scal_int, scal_real, scal_str);
                    default: begin
                        `uvm_warning(get_type_name(),
                            $sformatf("Unknown inbound msg_type: %s", msg_type))
                    end
                endcase
            end
        end
    endtask

    // -------------------------------------------------------------------
    // final_phase — flush and close
    // -------------------------------------------------------------------
    virtual function void final_phase(uvm_phase phase);
        dpi_flush();
        dpi_stream_close();
        `uvm_info(get_type_name(), "Stream closed", UVM_MEDIUM)
    endfunction

    // -------------------------------------------------------------------
    // Internal: dispatch severity message
    // -------------------------------------------------------------------
    protected function void dispatch_severity(
        string severity, string uvm_id, string message
    );
        case (severity)
            "info":
                `uvm_info(uvm_id, message, UVM_NONE)
            "warning":
                `uvm_warning(uvm_id, message)
            "error":
                `uvm_error(uvm_id, message)
            "fatal":
                `uvm_fatal(uvm_id, message)
            default:
                `uvm_warning(get_type_name(),
                    $sformatf("Unknown severity '%s': %s [%s]",
                              severity, message, uvm_id))
        endcase
    endfunction

    // -------------------------------------------------------------------
    // Internal: dispatch scalar — put into mailbox for other components
    // -------------------------------------------------------------------
    protected function void dispatch_scalar(
        string scal_name, string scal_type,
        longint scal_int, real scal_real, string scal_str
    );
        sim_stream_scalar_t s;
        s.name     = scal_name;
        s.col_type = scal_type;
        s.int_val  = scal_int;
        s.real_val = scal_real;
        s.str_val  = scal_str;

        if (scalar_mbox.try_put(s) == 0) begin
            `uvm_warning(get_type_name(),
                $sformatf("Scalar mailbox full, dropping scalar '%s'", scal_name))
        end
    endfunction

endclass : sim_stream_agent

`endif // SIM_STREAM_AGENT_SV
