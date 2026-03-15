# Getting Started with SimStream

This guide walks you through the fastest way to run a working SimStream system and explore how the components fit together.

---

## 1) Clone the repo (if you haven’t yet)

```bash
git clone https://github.com/dkmeador/simstream.git
cd simstream
```

---

## 2) Choose your workflow

### ✅ Quick path: Python-only (no simulator required)

This is the easiest way to verify the core messaging and check framework.

1) Install Python dependencies (requires Python 3.11+):

```bash
cd python
python -m pip install --upgrade pip
python -m pip install pyzmq msgpack pyarrow
```

2) Run the mock SystemVerilog publisher and the consumer:

```bash
# Terminal 1 (mock publisher)
python tests/mock_sv_publisher.py

# Terminal 2 (consumer)
python tests/example_consumer.py
```

You should see the consumer log bus events and (after a short delay) a latency error returned back to the publisher.

---

## 🧩 What this Python smoke test demonstrates

- The **publisher** sends schema + rows over ZeroMQ using MsgPack
- The **consumer** receives data, stores it in `TableStore`, and runs `SimCheck`-based checks
- The consumer can send messages back to the publisher (severity + scalars)

---

## 3) Full SV + Python integration (recommended via Docker)

For real use you’ll run a SystemVerilog simulator with the C++ DPI library and connect it to the Python consumer.
The easiest way to get all dependencies is to use the provided Docker environment.

### 3.1) Start the Docker dev container

```bash
cd docker
./compose.sh run -it simstream-dev /bin/bash
```

Inside the container, you’ll be at `/home/devuser/workspace`.

### 3.2) Build the C++ DPI library

```bash
cd cpp/build
cmake -DSIM_DPI_INCLUDE=/usr/share/verilator/include/vltstd ..
cmake --build .
```

### 3.3) Build and run an SV example with Verilator

```bash
cd ../..  # back to workspace root
cd sv

# Create sim_main.cpp if not already present (see python/tests/README.md)
# Then build:
verilator --timing -cc tb_minimal.sv --sv --top-module tb_minimal \
  -CFLAGS "-I." \
  -LDFLAGS "-L../cpp/build -lsimstream_dpi -lzmq" \
  --exe sim_main.cpp
make -C obj_dir -j
```

### 3.4) Run the Python consumer + SV simulation

Open two terminals (inside the container):

```bash
# Terminal A: consumer
cd python/tests
python example_consumer.py

# Terminal B: simulator
cd sv
./obj_dir/Vtb_minimal
```

You should observe the same checks and logging behavior as the mock publisher test.

---

## 4) Next steps (customizing for your project)

### Add a new table/row stream from SV

- Define your table schema in SV and send a `schema` message once before any rows.
- Send rows with timestamps using the C++ DPI helpers (`row_begin`, `row_add_*`, `row_commit`).

### Add a new check in Python

- Subclass `simstream.SimCheck` and implement `async def run(self, trigger_row, context)`.
- Register it with `SimBus.register_check()`.

---

## 🧠 Tips

- Logs are written to `sim_logs/` by default (CSV or Parquet).
- Use `python -m pip install -e python` to install the package in editable mode if you want to import `simstream` from elsewhere.
- If you run into missing dependencies (e.g., `zmq`, `msgpack-cxx`, or simulator headers), the Docker environment generally provides a working baseline.

---

