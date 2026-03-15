# SimStream Test Harness

Two-terminal smoke test for the full Python stack without needing a simulator.

## What it tests

```
mock_sv_publisher.py          example_consumer.py
  ├── dut    PUB :5555   →→→→   ReceiverThread(dut)
  │          PULL :5560  ←←←←   SenderThread
  ├── bmodel PUB :5556   →→→→   ReceiverThread(bmodel)
  │          PULL :5561  ←←←←   SenderThread
  └── emits latency spike        LatencyCheck fires → error back to dut
      at t=5000 ns               ThroughputCheck
                                 BusEventLogger
                                 TableStore post-run query
```

## Setup

```bash
cd simstream/python
pip install pyzmq msgpack pyarrow   # pyarrow optional; use CSV if absent
```

## Run

```bash
# Terminal 1 — mock publisher (mimics SV/C++ DPI layer)
python tests/mock_sv_publisher.py

# Terminal 2 — consumer (the SimBus + checks)
python tests/example_consumer.py
```

## Expected output

**Terminal 1 (publisher)** — at t≈5000 ns you should see the error bounce back:
```
[dut] ← INBOUND SEVERITY  [ERROR] LATENCY_EXCEEDED: DUT latency 50.00 ns exceeds bmodel ...
```

**Terminal 2 (consumer)** — steady stream of BUS EVENT log lines, then the
error firing, then the post-run table summary:
```
BUS EVENT  t=10.0 ns  id=0  name=BUS_OP_0
...
simstream.check_context  ERROR  sent error[LATENCY_EXCEEDED] → ['dut']: DUT latency 50.00 ns ...
...
--- Post-run TableStore query ---
Known tables: [('dut', 'perf_counters'), ('dut', 'bus_events'), ('bmodel', 'perf_counters'), ...]
  dut.perf_counters:  N rows in memory, latest 3 timestamps: [...]
```

Log files (CSV) are written to `sim_logs/` in the working directory.

## Adjust the spike

Edit `mock_sv_publisher.py`:
```python
dut = MockSimulator(
    MockSimConfig(
        latency_spike_at_ns=5000.0,    # when the spike fires (ns)
        latency_spike_value=50.0,      # spike magnitude (should be >> bmodel * 1.1)
    ), ...
)
```

## SV testbench

`sv/tb_sim_stream_example.sv` is a compilable UVM testbench that exercises
the same data path from the SV side.  Run it alongside `example_consumer.py`
instead of `mock_sv_publisher.py`.  See the compile command at the top of
that file for VCS flags.

### Minimal Verilog example with Verilator

For a lightweight, non‑UVM simulation that works with open‑source tools, use
`sv/tb_minimal.sv` with **Verilator** (Icarus does not support DPI-C).

**⚠️ Must run inside the Docker container** to have all dependencies
(Verilator, ZeroMQ, MsgPack headers, C++ toolchain).

**Quick start:**

```bash
# Terminal 1: Launch the container
cd docker
./compose.sh run -it simstream-dev /bin/bash

# Inside container:
cd ../cpp/build
cmake -DSIM_DPI_INCLUDE=/usr/share/verilator/include/vltstd ..
cmake --build .

# Now compile the testbench with Verilator
cd ../../sv

# Create sim_main.cpp first (see below)
# note: Verilator requires that all variables be declared at the start of a
#       procedural block (initial/always); tb_minimal.sv already follows this
#       convention, but a stray declaration later in the block will trigger a
#       syntax error or internal fault when using `--timing`.
verilator --timing -cc tb_minimal.sv \
    --sv --top-module tb_minimal \
    -CFLAGS "-I." \
    -LDFLAGS "-L../cpp/build -lsimstream_dpi -lzmq" \
    --exe sim_main.cpp
make -C obj_dir -j

# Terminal 2 (from within container, or new terminal):
cd ../python/tests
python example_consumer.py &
../../sv/obj_dir/Vtb_minimal
```

**Step 1: Create `sim_main.cpp`** inside the container:

```bash
cat > /home/devuser/workspace/sv/sim_main.cpp << 'EOF'
#include "Vtb_minimal.h"
#include "verilated.h"

int main(int argc, char** argv) {
    Verilated::commandArgs(argc, argv);
    Vtb_minimal* top = new Vtb_minimal;
    while (!Verilated::gotFinish()) {
        top->clk = !top->clk;
        top->eval();
    }
    delete top;
    return 0;
}
EOF
```

**Step 2: Build the DPI library and compile testbench** (as shown above).

**Step 3: Run simulator and consumer** in parallel.

The minimal testbench runs for a fixed number of cycles and then exits; the
consumer behaves exactly as it would with the mock publisher.  Adjust cycle
count or spike timing by editing `sv/tb_minimal.sv`.


