#include "relay/transport/frame.hpp"

#include <algorithm>
#include <array>
#include <limits>

namespace relay::transport {
namespace {

constexpr std::array<std::byte, 4> kMagic{
    std::byte{'R'}, std::byte{'L'}, std::byte{'Y'}, std::byte{'1'},
};

bool is_valid_operation(const std::uint8_t value) {
    if (value >= static_cast<std::uint8_t>(Operation::AuthInit) &&
        value <= static_cast<std::uint8_t>(Operation::AuthOk)) return true;
    return (value >= static_cast<std::uint8_t>(Operation::Ping) &&
            value <= static_cast<std::uint8_t>(Operation::Shutdown)) ||
           (value >= static_cast<std::uint8_t>(Operation::BeginTransfer) &&
            value <= static_cast<std::uint8_t>(Operation::TransferStatusResponse));
}

bool is_valid_error_code(const std::uint16_t value) {
    switch (static_cast<common::ErrorCode>(value)) {
    case common::ErrorCode::InvalidArgument:
    case common::ErrorCode::InvalidConfiguration:
    case common::ErrorCode::InvalidState:
    case common::ErrorCode::ProtocolError:
    case common::ErrorCode::TransportError:
    case common::ErrorCode::StorageError:
    case common::ErrorCode::IntegrityError:
    case common::ErrorCode::Conflict:
    case common::ErrorCode::ResourceExhausted:
    case common::ErrorCode::Timeout:
    case common::ErrorCode::Disconnected:
    case common::ErrorCode::NotImplemented:
        return true;
    case common::ErrorCode::None:
        return false;
    }
    return false;
}

void write_u32_be(std::byte* output, const std::uint32_t value) {
    output[0] = static_cast<std::byte>((value >> 24U) & 0xffU);
    output[1] = static_cast<std::byte>((value >> 16U) & 0xffU);
    output[2] = static_cast<std::byte>((value >> 8U) & 0xffU);
    output[3] = static_cast<std::byte>(value & 0xffU);
}

std::uint32_t read_u32_be(const std::byte* input) {
    return (static_cast<std::uint32_t>(input[0]) << 24U) |
           (static_cast<std::uint32_t>(input[1]) << 16U) |
           (static_cast<std::uint32_t>(input[2]) << 8U) |
           static_cast<std::uint32_t>(input[3]);
}

common::EngineError protocol_error(std::string message) {
    return {common::ErrorCode::ProtocolError, std::move(message)};
}

} // namespace

common::EngineError encode_frame(
    const Frame& frame,
    const std::size_t max_payload_bytes,
    std::vector<std::byte>& encoded) {
    if (frame.protocol_version != kProtocolVersion && frame.protocol_version != kAuthenticatedProtocolVersion) {
        return protocol_error("unsupported protocol version");
    }
    if (!is_valid_operation(static_cast<std::uint8_t>(frame.operation))) {
        return protocol_error("invalid opcode");
    }
    if (frame.protocol_version == kProtocolVersion &&
        static_cast<std::uint8_t>(frame.operation) >= static_cast<std::uint8_t>(Operation::AuthInit) &&
        static_cast<std::uint8_t>(frame.operation) <= static_cast<std::uint8_t>(Operation::AuthOk)) {
        return protocol_error("authentication opcode requires protocol version 2");
    }

    const std::size_t error_prefix_size = frame.operation == Operation::Error ? 2U : 0U;
    if (frame.operation == Operation::Error && !is_valid_error_code(static_cast<std::uint16_t>(frame.error_code))) {
        return protocol_error("error frame requires a valid nonzero error code");
    }
    if (frame.payload.size() > max_payload_bytes || error_prefix_size > max_payload_bytes - frame.payload.size()) {
        return {common::ErrorCode::ResourceExhausted, "frame payload exceeds configured maximum"};
    }

    const std::size_t wire_payload_size = frame.payload.size() + error_prefix_size;
    if (wire_payload_size > std::numeric_limits<std::uint32_t>::max()) {
        return {common::ErrorCode::ResourceExhausted, "frame payload exceeds protocol length range"};
    }

    encoded.assign(kFrameHeaderSize + wire_payload_size, std::byte{0});
    std::copy(kMagic.begin(), kMagic.end(), encoded.begin());
    encoded[4] = static_cast<std::byte>(frame.protocol_version);
    encoded[5] = static_cast<std::byte>(frame.operation);
    write_u32_be(encoded.data() + 6, frame.request_id);
    write_u32_be(encoded.data() + 10, static_cast<std::uint32_t>(wire_payload_size));

    std::size_t payload_offset = kFrameHeaderSize;
    if (error_prefix_size != 0) {
        const auto code = static_cast<std::uint16_t>(frame.error_code);
        encoded[payload_offset] = static_cast<std::byte>((code >> 8U) & 0xffU);
        encoded[payload_offset + 1] = static_cast<std::byte>(code & 0xffU);
        payload_offset += error_prefix_size;
    }
    std::copy(frame.payload.begin(), frame.payload.end(), encoded.begin() + static_cast<std::ptrdiff_t>(payload_offset));
    return {};
}

common::EngineError decode_frame_header(
    const std::span<const std::byte> header_bytes,
    const std::size_t max_payload_bytes,
    FrameHeader& header) {
    if (header_bytes.size() != kFrameHeaderSize) {
        return protocol_error("frame header must be exactly 14 bytes");
    }
    if (!std::equal(kMagic.begin(), kMagic.end(), header_bytes.begin())) {
        return protocol_error("invalid frame magic");
    }

    const auto version = static_cast<std::uint8_t>(header_bytes[4]);
    if (version != kProtocolVersion && version != kAuthenticatedProtocolVersion) {
        return protocol_error("unsupported protocol version");
    }

    const auto opcode = static_cast<std::uint8_t>(header_bytes[5]);
    if (!is_valid_operation(opcode)) {
        return protocol_error("invalid opcode");
    }
    if (version == kProtocolVersion && opcode >= static_cast<std::uint8_t>(Operation::AuthInit) &&
        opcode <= static_cast<std::uint8_t>(Operation::AuthOk)) {
        return protocol_error("authentication opcode requires protocol version 2");
    }
    const std::uint32_t payload_size = read_u32_be(header_bytes.data() + 10);
    if (static_cast<std::uint64_t>(payload_size) > static_cast<std::uint64_t>(max_payload_bytes)) {
        return {common::ErrorCode::ResourceExhausted, "frame payload exceeds configured maximum"};
    }
    if (opcode == static_cast<std::uint8_t>(Operation::Error) && payload_size < 2U) {
        return protocol_error("error frame is missing its error code");
    }

    header.protocol_version = version;
    header.operation = static_cast<Operation>(opcode);
    header.request_id = read_u32_be(header_bytes.data() + 6);
    header.payload_size = payload_size;
    return {};
}

common::EngineError decode_frame(
    const std::span<const std::byte> encoded,
    const std::size_t max_payload_bytes,
    Frame& frame) {
    if (encoded.size() < kFrameHeaderSize) {
        return protocol_error("truncated frame header");
    }

    FrameHeader header;
    const auto header_error = decode_frame_header(encoded.first(kFrameHeaderSize), max_payload_bytes, header);
    if (!header_error.ok()) {
        return header_error;
    }

    const std::size_t expected_size = kFrameHeaderSize + static_cast<std::size_t>(header.payload_size);
    if (encoded.size() < expected_size) {
        return protocol_error("truncated frame payload");
    }
    if (encoded.size() != expected_size) {
        return protocol_error("trailing bytes after frame payload");
    }

    Frame decoded;
    decoded.protocol_version = header.protocol_version;
    decoded.operation = header.operation;
    decoded.request_id = header.request_id;

    auto payload = encoded.subspan(kFrameHeaderSize);
    if (decoded.operation == Operation::Error) {
        const auto code = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(payload[0]) << 8U) |
            static_cast<std::uint16_t>(payload[1]));
        if (!is_valid_error_code(code)) {
            return protocol_error("invalid error code in frame");
        }
        decoded.error_code = static_cast<common::ErrorCode>(code);
        payload = payload.subspan(2);
    }
    decoded.payload.assign(payload.begin(), payload.end());
    frame = std::move(decoded);
    return {};
}

Frame make_error_frame(
    const std::uint32_t request_id,
    const common::ErrorCode code,
    const std::string_view message) {
    Frame frame;
    frame.request_id = request_id;
    frame.operation = Operation::Error;
    frame.error_code = code;
    frame.payload.reserve(message.size());
    for (const char character : message) {
        frame.payload.push_back(static_cast<std::byte>(static_cast<unsigned char>(character)));
    }
    return frame;
}

} // namespace relay::transport
