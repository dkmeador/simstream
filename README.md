# SimStream

**SimStream** is a lightweight telemetry + control bus for connecting SystemVerilog simulations to external processes (Python, etc.) via ZeroMQ and MessagePack.

It is designed to make it easy to stream time-stamped table rows and scalar values out of a simulator, and to send control/configuration messages (including UVM-style severity reports) back into the simulation.

---

## ✅ What this project provides

- **SV → Python (or any process)**: publish structured, timestamped data (tables + scalars) from your simulation.
- **Python → SV**: send config/control scalars and UVM severity reports back into the simulator.
- **Pluggable consumer framework**: build checks, monitors, loggers, and post-run analysis in Python.
- **Language-agnostic transport**: uses ZeroMQ PUB/PULL + MessagePack.
- **Optional logging**: CSV (default) or Parquet (if `pyarrow` installed).

---

## 🗂 Repository layout

- `python/` — Python package and examples
  - `simstream/` — core library (SimBus, SimCheck, TableStore, etc.)
  - `tests/` — runnable examples:
    - `mock_sv_publisher.py` — simulates the SV/DPI side (no simulator needed)
    - `example_consumer.py` — demonstrates checks, logging, and post-run queries

- `cpp/` — C++ DPI implementation (builds `libsimstream_dpi.so`)
  - `include/` — public headers
  - `src/` — DPI implementation, message packing, and socket plumbing

- `sv/` — SystemVerilog harnesses and UVM agent
  - `sim_stream_agent.sv` — UVM component that integrates with the C++ DPI library
  - `tb_minimal.sv` / `tb_sim_stream_example.sv` — example testbenches

- `docker/` — dockerized development environment (includes Verilator, ZeroMQ, msgpack, etc.)

---

## 📦 Dependencies

### Python

- Python **3.11+**
- `pyzmq` (ZeroMQ bindings)
- `msgpack` (serialization)
- `pyarrow` (optional; enables Parquet logging)

### C++ / SystemVerilog

- CMake **3.20+**
- A C++17 toolchain
- `libzmq` + `cppzmq` (ZeroMQ C++ bindings)
- `msgpack-cxx` (header-only)
- A SystemVerilog simulator (e.g., **VCS**, **Xcelium**, **Questa**, or **Verilator**)

> 🐳 **Recommended:** Use the provided Docker environment (`docker/`) to avoid dependency headaches.

---

## 🚀 Quick start (Python smoke test)

This requires only Python dependencies and no simulator.

```bash
cd python
pip install -r <(cat <<'EOF'
pyzmq
msgpack
pyarrow
EOF
)
python tests/mock_sv_publisher.py &
python tests/example_consumer.py
```

You should see the consumer logging bus events and (after a small delay) a latency error message being sent back to the mock publisher.

---

## 🧪 Running with SystemVerilog + Verilator (open source)

1) Launch the Docker dev container:

```bash
cd docker
./compose.sh run -it simstream-dev /bin/bash
```

2) Inside the container, build the C++ DPI library:

```bash
cd /home/devuser/workspace/cpp/build
cmake -DSIM_DPI_INCLUDE=/usr/share/verilator/include/vltstd ..
cmake --build .
```

3) Compile the minimal SV testbench with Verilator (also inside the container):

```bash
cd /home/devuser/workspace/sv
# create sim_main.cpp if not already present (see python/tests/README.md for script)
verilator --timing -cc tb_minimal.sv --sv --top-module tb_minimal \
  -CFLAGS "-I." \
  -LDFLAGS "-L../cpp/build -lsimstream_dpi -lzmq" \
  --exe sim_main.cpp
make -C obj_dir -j
```

4) In one terminal, run the consumer:

```bash
cd /home/devuser/workspace/python/tests
python example_consumer.py
```

5) In another terminal, run the Verilator simulation:

```bash
cd /home/devuser/workspace/sv
./obj_dir/Vtb_minimal
```

---

## 📚 More documentation

- `python/tests/README.md` — example usage and SV testbench notes (including both UVM and Verilator workflows)
- `GETTING_STARTED.md` — step-by-step onboarding for new users

---

## 🛠️ Extending SimStream

### Python side
- Create `SimCheck` subclasses to implement custom checks / monitors. See `python/tests/example_consumer.py`.
- Use `SimBus` and `TableStore` to route data between sims and query history.

### SV side
- Use `sim_stream_agent` (UVM) or DPI API directly to publish rows and scalars.
- Send data back to Python by using `dpi_send_severity()` and `dpi_send_scalar()`.

---

## 📄 License

[Add project license information here]
