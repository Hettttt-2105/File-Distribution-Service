#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "relay/common/error.hpp"

namespace relay::transport {

enum class Operation : std::uint8_t {
    Ping = 0x01,
    Pong = 0x02,
    Error = 0x03,
    Shutdown = 0x04,
    BeginTransfer = 0x10,
    BeginTransferAck = 0x11,
    ChunkData = 0x12,
    ChunkAck = 0x13,
    FinalizeTransfer = 0x14,
    FinalizeTransferAck = 0x15,
    TransferError = 0x16,
    AbortTransfer = 0x17,
    AbortTransferAck = 0x18,
    TransferStatusRequest = 0x19,
    TransferStatusResponse = 0x1A,
    ExportRequest = 0x1B,
    ExportMetadata = 0x1C,
    ExportChunk = 0x1D,
    ExportComplete = 0x1E,
    ReleaseFinalized = 0x1F,
    ReleaseFinalizedAck = 0x20,
    ExportAck = 0x21,
    ExportAckAck = 0x22,
    AuthInit = 0x05,
    AuthChallenge = 0x06,
    AuthProof = 0x07,
    AuthOk = 0x08,
};

inline constexpr std::uint8_t kProtocolVersion = 0x01;
inline constexpr std::uint8_t kAuthenticatedProtocolVersion = 0x02;
inline constexpr std::size_t kAuthenticationSecretSize = 32;
inline constexpr std::size_t kAuthenticationNonceSize = 32;
inline constexpr std::size_t kFrameHeaderSize = 14;

struct FrameHeader {
    std::uint8_t protocol_version{kProtocolVersion};
    Operation operation{Operation::Ping};
    std::uint32_t request_id{0};
    std::uint32_t payload_size{0};
};

// Message model; payload serialization is performed by the independent codec.
struct Frame {
    std::uint8_t protocol_version{kProtocolVersion};
    std::uint32_t request_id{0};
    Operation operation{Operation::Ping};
    common::ErrorCode error_code{common::ErrorCode::None};
    std::vector<std::byte> payload;
};

[[nodiscard]] common::EngineError encode_frame(
    const Frame& frame,
    std::size_t max_payload_bytes,
    std::vector<std::byte>& encoded);

[[nodiscard]] common::EngineError decode_frame_header(
    std::span<const std::byte> header_bytes,
    std::size_t max_payload_bytes,
    FrameHeader& header);

[[nodiscard]] common::EngineError decode_frame(
    std::span<const std::byte> encoded,
    std::size_t max_payload_bytes,
    Frame& frame);

[[nodiscard]] Frame make_error_frame(
    std::uint32_t request_id,
    common::ErrorCode code,
    std::string_view message);

} // namespace relay::transport
