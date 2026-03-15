cmake_minimum_required(VERSION 3.20)
project(simstream_dpi CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ---------------------------------------------------------------------------
# Dependencies
# ---------------------------------------------------------------------------

# ZeroMQ
find_package(cppzmq REQUIRED)   # or pkg_check_modules(ZMQ libzmq)

# msgpack-c (header-only, C++17 variant)
find_package(msgpack-cxx REQUIRED)

# The simulator's DPI header — override with -DSIM_DPI_INCLUDE=<path>
if(NOT DEFINED SIM_DPI_INCLUDE)
    message(WARNING "SIM_DPI_INCLUDE not set — svdpi.h may not be found. "
                    "Set -DSIM_DPI_INCLUDE=/path/to/simulator/include")
    set(SIM_DPI_INCLUDE "")
endif()

# ---------------------------------------------------------------------------
# Shared library: simstream_dpi
# ---------------------------------------------------------------------------

add_library(simstream_dpi SHARED
    src/dpi_exports.cpp
)

target_include_directories(simstream_dpi
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
    PRIVATE
        ${SIM_DPI_INCLUDE}
)

target_link_libraries(simstream_dpi
    PRIVATE
        cppzmq
        msgpack-cxx
)

# Position-independent code required for shared libraries
set_target_properties(simstream_dpi PROPERTIES
    POSITION_INDEPENDENT_CODE ON
    OUTPUT_NAME "simstream_dpi"
)

# ---------------------------------------------------------------------------
# Install
# ---------------------------------------------------------------------------

install(TARGETS simstream_dpi
    LIBRARY DESTINATION lib
)
install(DIRECTORY include/
    DESTINATION include/simstream
)
