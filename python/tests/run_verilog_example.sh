#!/usr/bin/env bash
# Helper script to build the DPI library for Verilator.
# Icarus does not support DPI-C, so only Verilator is supported.
#
# ⚠️ MUST RUN INSIDE DOCKER CONTAINER ⚠️
#
# Usage (from docker container shell):
#   ./python/tests/run_verilog_example.sh
#
# To enter container:
#   cd docker/
#   ./compose.sh run -it simstream-dev /bin/bash
#
# See README.md for full Verilator compilation steps.

set -euo pipefail

# Check if running in container
if [[ ! -f /.dockerenv ]]; then
    echo "ERROR: This script must run inside the Docker container."
    echo ""
    echo "To enter the container:"
    echo "  cd docker/"
    echo "  ./compose.sh run -it simstream-dev /bin/bash"
    echo ""
    echo "Then run:"
    echo "  ./python/tests/run_verilog_example.sh"
    exit 1
fi

ROOT=$(realpath "$(dirname "$0")/../..")
CPP_DIR="$ROOT/cpp"
SV_DIR="$ROOT/sv"

echo "SimStream Verilog example (Verilator only)"
echo "==========================================="
echo ""

# Check for Verilator
if ! command -v verilator &> /dev/null; then
    echo "ERROR: verilator not found. Install with: sudo apt install verilator"
    exit 1
fi

# Check for Verilator DPI header
if [[ ! -f /usr/share/verilator/include/vltstd/svdpi.h ]]; then
    echo "ERROR: Verilator DPI header not found"
    echo "Expected at: /usr/share/verilator/include/vltstd/svdpi.h"
    echo "Install Verilator with: sudo apt install verilator"
    exit 1
fi

build_dpi() {
    echo ""
    echo "[1/3] Building C++ DPI library..."
    # Clean stale CMake cache that might exist from different paths
    rm -rf "$CPP_DIR/build"
    mkdir -p "$CPP_DIR/build"
    pushd "$CPP_DIR/build" >/dev/null
    export SIM_DPI_INCLUDE=/usr/share/verilator/include/vltstd
    cmake -DSIM_DPI_INCLUDE="$SIM_DPI_INCLUDE" ..
    cmake --build .
    popd >/dev/null
    echo "✓ DPI library built successfully"
}

build_dpi

echo ""
echo "[2/3] Manual Verilator compilation step required"
echo "See README.md for full instructions."
echo ""
echo "Quick reference:"
echo "  1. Create sv/sim_main.cpp (see README.md)"
echo "  2. cd sv"
echo "  3. verilator --timing -cc tb_minimal.sv --sv --top-module tb_minimal \\"
echo "       -CFLAGS '-I.' \\"
echo "       -LDFLAGS '-L../cpp/build -lsimstream_dpi -lzmq' --exe sim_main.cpp"
echo "  4. make -C obj_dir -j"
echo ""
echo "[3/3] When Verilator binary is ready, run:"
echo "  cd python/tests"
echo "  LD_LIBRARY_PATH=$CPP_DIR/build python example_consumer.py &"
echo "  ../$SV_DIR/obj_dir/Vtb_minimal"
