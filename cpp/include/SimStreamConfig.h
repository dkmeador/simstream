// SimStreamConfig.h
//
// Configuration for a SimStream instance.
// Passed to SimStream constructor or to dpi_stream_init().
//
// All string fields are plain std::string; endpoints follow ZMQ URI format:
//   tcp://hostname:port
//
// Buffer and polling parameters have conservative defaults that work for
// most simulations; tune them for your performance requirements.

#pragma once

#include <cstdint>
#include <string>

namespace simstream {

struct SimStreamConfig {
    // ---------------------------------------------------------------
    // Identity
    // ---------------------------------------------------------------

    /// Unique identifier for this simulation instance.
    /// Used as the ZMQ topic prefix and embedded in every message.
    std::string sim_id;

    // ---------------------------------------------------------------
    // ZMQ endpoints
    // ---------------------------------------------------------------

    /// PUB socket endpoint — Python subscribes to this.
    /// Example: "tcp://*:5555"
    std::string pub_endpoint;

    /// PULL socket endpoint — Python pushes to this (SV pulls).
    /// Example: "tcp://localhost:5560"
    std::string pull_endpoint;

    // ---------------------------------------------------------------
    // Outbound buffer
    // ---------------------------------------------------------------

    /// Maximum number of rows to buffer before a forced flush.
    /// Each row is one msgpack-encoded dict.  When this count is reached,
    /// all buffered rows are transmitted immediately regardless of the
    /// poll interval.
    uint32_t buffer_depth = 256;

    // ---------------------------------------------------------------
    // Inbound poll
    // ---------------------------------------------------------------

    /// How many simulation clock cycles to wait between inbound polls.
    /// The SV component calls dpi_poll() every N cycles in its run phase.
    /// Smaller values = lower latency for error injection; larger = less DPI overhead.
    uint32_t poll_interval_cycles = 100;

    // ---------------------------------------------------------------
    // ZMQ socket options
    // ---------------------------------------------------------------

    /// ZMQ send high-water mark for the PUB socket.
    /// Messages are dropped (not buffered) if the HWM is reached.
    int pub_sndhwm = 10000;

    /// Linger time in milliseconds for ZMQ sockets on close.
    /// 0 = discard unsent messages immediately on close.
    /// -1 = block until all messages are sent.
    int linger_ms = 100;
};

} // namespace simstream
