#pragma once

#include "relay/transport/tcp_socket.hpp"
#include "relay/transport/frame.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <span>
#include <vector>

namespace relay::transport::detail {

inline common::EngineError send_frame(
    TcpSocket& socket,
    const Frame& frame,
    const std::size_t max_payload_bytes,
    const std::chrono::milliseconds timeout) {
    Frame bounded_frame = frame;
    if (bounded_frame.operation == Operation::Error && max_payload_bytes >= 2 &&
        bounded_frame.payload.size() > max_payload_bytes - 2) {
        bounded_frame.payload.resize(max_payload_bytes - 2);
    }
    std::vector<std::byte> encoded;
    const auto encode_error = encode_frame(bounded_frame, max_payload_bytes, encoded);
    if (!encode_error.ok()) {
        return encode_error;
    }
    return socket.send_all(encoded, timeout);
}

inline common::EngineError receive_frame(
    TcpSocket& socket,
    const std::size_t max_payload_bytes,
    const std::chrono::milliseconds timeout,
    Frame& frame,
    FrameHeader& header) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    std::array<std::byte, kFrameHeaderSize> header_bytes{};
    const auto receive_header_error = socket.receive_exact_until(header_bytes, deadline);
    if (!receive_header_error.ok()) {
        return receive_header_error;
    }

    const auto decode_header_error = decode_frame_header(header_bytes, max_payload_bytes, header);
    if (!decode_header_error.ok()) {
        return decode_header_error;
    }

    std::vector<std::byte> encoded(kFrameHeaderSize + static_cast<std::size_t>(header.payload_size));
    std::copy(header_bytes.begin(), header_bytes.end(), encoded.begin());
    if (header.payload_size > 0) {
        const auto payload = std::span<std::byte>{encoded}.subspan(kFrameHeaderSize);
        const auto receive_payload_error = socket.receive_exact_until(payload, deadline);
        if (!receive_payload_error.ok()) {
            return receive_payload_error;
        }
    }

    return decode_frame(encoded, max_payload_bytes, frame);
}

} // namespace relay::transport::detail
