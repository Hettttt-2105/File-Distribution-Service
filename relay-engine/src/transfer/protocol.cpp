#include "relay/transfer/protocol.hpp"

#include <algorithm>
#include <cctype>
#include <limits>
#include <type_traits>
#include <utility>

namespace relay::transfer {
namespace {

common::EngineError invalid(std::string message) {
    return {common::ErrorCode::ProtocolError, std::move(message)};
}

bool valid_utf8(std::string_view text) {
    const auto* bytes = reinterpret_cast<const unsigned char*>(text.data());
    std::size_t i = 0;
    while (i < text.size()) {
        const auto first = bytes[i++];
        if (first <= 0x7fU) continue;
        if (first >= 0xc2U && first <= 0xdfU) {
            if (i >= text.size() || (bytes[i++] & 0xc0U) != 0x80U) return false;
        } else if (first >= 0xe0U && first <= 0xefU) {
            if (i + 1 >= text.size()) return false;
            const auto second = bytes[i++];
            const auto third = bytes[i++];
            if ((third & 0xc0U) != 0x80U ||
                (first == 0xe0U && (second < 0xa0U || second > 0xbfU)) ||
                (first == 0xedU && (second < 0x80U || second > 0x9fU)) ||
                ((first != 0xe0U && first != 0xedU) && (second & 0xc0U) != 0x80U)) return false;
        } else if (first >= 0xf0U && first <= 0xf4U) {
            if (i + 2 >= text.size()) return false;
            const auto second = bytes[i++];
            const auto third = bytes[i++];
            const auto fourth = bytes[i++];
            if ((third & 0xc0U) != 0x80U || (fourth & 0xc0U) != 0x80U ||
                (first == 0xf0U && (second < 0x90U || second > 0xbfU)) ||
                (first == 0xf4U && (second < 0x80U || second > 0x8fU)) ||
                ((first != 0xf0U && first != 0xf4U) && (second & 0xc0U) != 0x80U)) return false;
        } else return false;
    }
    return true;
}

class Writer {
public:
    void u8(std::uint8_t value) { bytes_.push_back(static_cast<std::byte>(value)); }
    void u16(std::uint16_t value) { u8(static_cast<std::uint8_t>(value >> 8U)); u8(static_cast<std::uint8_t>(value)); }
    void u32(std::uint32_t value) { for (int shift = 24; shift >= 0; shift -= 8) u8(static_cast<std::uint8_t>(value >> shift)); }
    void u64(std::uint64_t value) { for (int shift = 56; shift >= 0; shift -= 8) u8(static_cast<std::uint8_t>(value >> shift)); }
    void string(std::string_view value) { u16(static_cast<std::uint16_t>(value.size())); raw(std::as_bytes(std::span{value.data(), value.size()})); }
    void raw(std::span<const std::byte> value) { bytes_.insert(bytes_.end(), value.begin(), value.end()); }
    std::vector<std::byte> take() { return std::move(bytes_); }
private:
    std::vector<std::byte> bytes_;
};

class Reader {
public:
    explicit Reader(std::span<const std::byte> bytes) : bytes_(bytes) {}
    bool u8(std::uint8_t& value) { if (!has(1)) return false; value = static_cast<std::uint8_t>(bytes_[pos_++]); return true; }
    bool u16(std::uint16_t& value) { std::uint8_t a{}, b{}; if (!u8(a) || !u8(b)) return false; value = static_cast<std::uint16_t>((a << 8U) | b); return true; }
    bool u32(std::uint32_t& value) { value = 0; for (int i=0; i<4; ++i) { std::uint8_t b{}; if (!u8(b)) return false; value = (value << 8U) | b; } return true; }
    bool u64(std::uint64_t& value) { value = 0; for (int i=0; i<8; ++i) { std::uint8_t b{}; if (!u8(b)) return false; value = (value << 8U) | b; } return true; }
    bool string(std::string& value, std::size_t maximum) {
        std::uint16_t length{};
        if (!u16(length) || length > maximum || !has(length)) return false;
        if (length == 0) value.clear();
        else value.assign(reinterpret_cast<const char*>(bytes_.data() + pos_), length);
        pos_ += length;
        return true;
    }
    bool raw(std::size_t length, std::vector<std::byte>& value) {
        if (!has(length)) return false;
        value.assign(bytes_.begin() + static_cast<std::ptrdiff_t>(pos_), bytes_.begin() + static_cast<std::ptrdiff_t>(pos_ + length));
        pos_ += length;
        return true;
    }
    bool done() const { return pos_ == bytes_.size(); }
    std::size_t remaining() const { return bytes_.size() - pos_; }
private:
    bool has(std::size_t length) const { return length <= bytes_.size() - pos_; }
    std::span<const std::byte> bytes_;
    std::size_t pos_{0};
};

bool valid_error(common::ErrorCode value) {
    return value >= common::ErrorCode::InvalidArgument && value <= common::ErrorCode::NotImplemented;
}
bool valid_state(std::uint8_t value) { return value >= 1 && value <= 5; }
common::EngineError require_done(const Reader& reader) { return reader.done() ? common::EngineError{} : invalid("trailing bytes in application message"); }
common::EngineError require_ids(const std::string& transfer, const std::string& file) {
    return valid_identifier(transfer) && valid_identifier(file) ? common::EngineError{} : invalid("identifiers must be canonical UUID strings");
}

} // namespace

bool valid_identifier(std::string_view value) noexcept {
    if (value.size() != 36) return false;
    for (std::size_t i=0; i<value.size(); ++i) {
        if (i == 8 || i == 13 || i == 18 || i == 23) { if (value[i] != '-') return false; }
        else if (!std::isxdigit(static_cast<unsigned char>(value[i]))) return false;
    }
    return true;
}

bool valid_sha256(std::string_view value) noexcept {
    return value.size() == 64 && std::all_of(value.begin(), value.end(), [](char c) { return std::isxdigit(static_cast<unsigned char>(c)) != 0; });
}

transport::Operation opcode_for(const ApplicationMessage& message) noexcept {
    return std::visit([](const auto& value) {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<T, BeginTransfer>) return transport::Operation::BeginTransfer;
        if constexpr (std::is_same_v<T, BeginTransferAck>) return transport::Operation::BeginTransferAck;
        if constexpr (std::is_same_v<T, ChunkData>) return transport::Operation::ChunkData;
        if constexpr (std::is_same_v<T, ChunkAck>) return transport::Operation::ChunkAck;
        if constexpr (std::is_same_v<T, FinalizeTransfer>) return transport::Operation::FinalizeTransfer;
        if constexpr (std::is_same_v<T, FinalizeTransferAck>) return transport::Operation::FinalizeTransferAck;
        if constexpr (std::is_same_v<T, AbortTransfer>) return transport::Operation::AbortTransfer;
        if constexpr (std::is_same_v<T, AbortTransferAck>) return transport::Operation::AbortTransferAck;
        if constexpr (std::is_same_v<T, TransferStatusRequest>) return transport::Operation::TransferStatusRequest;
        if constexpr (std::is_same_v<T, TransferStatusResponse>) return transport::Operation::TransferStatusResponse;
        return transport::Operation::TransferError;
    }, message);
}

common::EngineError encode_application_message(const ApplicationMessage& message, const engine::EngineConfig& config, std::vector<std::byte>& payload) {
    Writer out;
    const auto result = std::visit([&](const auto& value) -> common::EngineError {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<T, BeginTransfer>) {
            auto ids = require_ids(value.transfer_id, value.file_id); if (!ids.ok()) return ids;
            if (value.file_size == 0 || value.file_size > config.max_file_bytes || value.chunk_size == 0 || value.chunk_size > config.max_chunk_bytes ||
                value.total_chunks == 0 || (value.file_size - 1) / value.chunk_size + 1 != value.total_chunks || value.total_chunks > config.max_chunks_per_transfer ||
                (value.expected_sha256 && !valid_sha256(*value.expected_sha256))) return invalid("invalid transfer metadata");
            out.string(value.transfer_id); out.string(value.file_id); out.u64(value.file_size); out.u32(value.chunk_size); out.u64(value.total_chunks);
            out.u8(value.expected_sha256 ? 1 : 0); if (value.expected_sha256) out.string(*value.expected_sha256);
        } else if constexpr (std::is_same_v<T, BeginTransferAck>) {
            auto ids = require_ids(value.transfer_id, value.file_id); if (!ids.ok()) return ids;
            if (value.chunk_size == 0 || value.chunk_size > config.max_chunk_bytes || value.total_chunks == 0 ||
                value.total_chunks > config.max_chunks_per_transfer || !valid_state(static_cast<std::uint8_t>(value.status))) return invalid("invalid transfer acknowledgement fields");
            out.string(value.transfer_id); out.string(value.file_id); out.u32(value.chunk_size); out.u64(value.total_chunks); out.u8(static_cast<std::uint8_t>(value.status));
        } else if constexpr (std::is_same_v<T, ChunkData>) {
            auto ids = require_ids(value.transfer_id, value.file_id); if (!ids.ok()) return ids;
            if (!valid_sha256(value.expected_sha256) || value.payload_length != value.payload.size() || value.payload_length == 0 ||
                value.payload_length > config.max_chunk_bytes || config.max_payload_bytes < 163 ||
                value.payload_length > config.max_payload_bytes - 162) return invalid("invalid chunk fields or payload length");
            out.string(value.transfer_id); out.string(value.file_id); out.u64(value.chunk_index); out.u64(value.offset); out.u32(value.payload_length); out.string(value.expected_sha256); out.raw(value.payload);
        } else if constexpr (std::is_same_v<T, ChunkAck>) {
            auto ids = require_ids(value.transfer_id, value.file_id); if (!ids.ok()) return ids;
            if ((value.accepted && value.error_code != common::ErrorCode::None) || (!value.accepted && !valid_error(value.error_code))) return invalid("invalid chunk acknowledgement status");
            out.string(value.transfer_id); out.string(value.file_id); out.u64(value.chunk_index); out.u8(value.accepted ? 1 : 0); out.u16(static_cast<std::uint16_t>(value.error_code));
        } else if constexpr (std::is_same_v<T, TransferStatusRequest>) {
            if (!valid_identifier(value.transfer_id)) return invalid("transfer ID must be a canonical UUID string");
            out.string(value.transfer_id);
        } else if constexpr (std::is_same_v<T, TransferStatusResponse>) {
            if (!valid_identifier(value.transfer_id) || value.state > 5) return invalid("invalid transfer status fields");
            if (value.state == 0) {
                if (value.expected_file_size || value.chunk_size || value.total_chunks || value.accepted_chunks || value.last_activity_unix_ms)
                    return invalid("NOT_FOUND status must not contain session metadata");
            } else {
                if (value.expected_file_size == 0 || value.expected_file_size > config.max_file_bytes ||
                    value.chunk_size == 0 || value.chunk_size > config.max_chunk_bytes || value.total_chunks == 0 ||
                    value.total_chunks > config.max_chunks_per_transfer ||
                    (value.expected_file_size - 1) / value.chunk_size + 1 != value.total_chunks ||
                    value.accepted_chunks > value.total_chunks || value.last_activity_unix_ms == 0)
                    return invalid("invalid transfer status metadata");
                if ((value.state == 1 && value.accepted_chunks != 0) ||
                    (value.state == 2 && (value.accepted_chunks == 0 || value.accepted_chunks >= value.total_chunks)) ||
                    ((value.state == 3 || value.state == 4) && value.accepted_chunks != value.total_chunks) ||
                    (value.state == 5 && value.accepted_chunks != 0))
                    return invalid("transfer status state conflicts with accepted chunk count");
            }
            out.string(value.transfer_id); out.u8(value.state); out.u64(value.expected_file_size);
            out.u32(value.chunk_size); out.u64(value.total_chunks); out.u64(value.accepted_chunks);
            out.u64(value.last_activity_unix_ms);
        } else if constexpr (std::is_same_v<T, FinalizeTransfer> || std::is_same_v<T, FinalizeTransferAck> ||
                             std::is_same_v<T, AbortTransfer> || std::is_same_v<T, AbortTransferAck>) {
            auto ids = require_ids(value.transfer_id, value.file_id); if (!ids.ok()) return ids;
            out.string(value.transfer_id); out.string(value.file_id);
            if constexpr (std::is_same_v<T, FinalizeTransferAck>) {
                if ((value.finalized && value.missing_chunk_count != 0) || (!value.finalized && value.missing_chunk_count == 0)) return invalid("invalid finalization acknowledgement fields");
                out.u8(value.finalized ? 1 : 0); out.u64(value.missing_chunk_count);
            } else if constexpr (std::is_same_v<T, AbortTransferAck>) {
                out.u8(value.removed ? 1 : 0);
            }
        } else {
            if (!valid_error(value.error_code) || value.message.size() > std::numeric_limits<std::uint16_t>::max() || !valid_utf8(value.message)) return invalid("invalid transfer error");
            if (config.max_payload_bytes < 4) return {common::ErrorCode::ResourceExhausted, "payload limit cannot encode a transfer error"};
            const auto message_limit = std::min<std::size_t>(std::numeric_limits<std::uint16_t>::max(), config.max_payload_bytes - 4);
            auto message_size = std::min(value.message.size(), message_limit);
            if (message_size < value.message.size()) {
                while (message_size > 0 &&
                       (static_cast<unsigned char>(value.message[message_size]) & 0xc0U) == 0x80U) --message_size;
            }
            out.u16(static_cast<std::uint16_t>(value.error_code)); out.string(std::string_view{value.message}.substr(0, message_size));
        }
        return {};
    }, message);
    if (!result.ok()) return result;
    payload = out.take();
    if (payload.size() > config.max_payload_bytes) return {common::ErrorCode::ResourceExhausted, "application message exceeds configured payload limit"};
    return {};
}

common::EngineError decode_application_message(transport::Operation opcode, std::span<const std::byte> payload, const engine::EngineConfig& config, ApplicationMessage& message) {
    if (payload.size() > config.max_payload_bytes) return {common::ErrorCode::ResourceExhausted, "application message exceeds configured payload limit"};
    Reader in{payload};
    ApplicationMessage decoded_message;
    std::string transfer, file;
    auto ids = [&]() { return in.string(transfer, 36) && in.string(file, 36) && valid_identifier(transfer) && valid_identifier(file); };
    common::EngineError result;
    switch (opcode) {
    case transport::Operation::TransferStatusRequest: {
        TransferStatusRequest v;
        if (!in.string(v.transfer_id, 36) || !valid_identifier(v.transfer_id)) return invalid("malformed TRANSFER_STATUS_REQUEST UUID");
        decoded_message=std::move(v); break;
    }
    case transport::Operation::TransferStatusResponse: {
        TransferStatusResponse v;
        if (!in.string(v.transfer_id, 36) || !valid_identifier(v.transfer_id) || !in.u8(v.state) ||
            !in.u64(v.expected_file_size) || !in.u32(v.chunk_size) || !in.u64(v.total_chunks) ||
            !in.u64(v.accepted_chunks) || !in.u64(v.last_activity_unix_ms)) return invalid("malformed TRANSFER_STATUS_RESPONSE");
        ApplicationMessage candidate = v; std::vector<std::byte> check;
        result = encode_application_message(candidate, config, check); if (!result.ok()) return result;
        decoded_message=std::move(v); break;
    }
    case transport::Operation::BeginTransfer: {
        BeginTransfer v; std::uint8_t has_hash{}; std::string hash;
        if (!ids() || !in.u64(v.file_size) || !in.u32(v.chunk_size) || !in.u64(v.total_chunks) || !in.u8(has_hash) || has_hash > 1 || (has_hash && !in.string(hash, 64))) return invalid("truncated or malformed BEGIN_TRANSFER");
        v.transfer_id=transfer; v.file_id=file; if (has_hash) v.expected_sha256=hash;
        ApplicationMessage candidate=v; std::vector<std::byte> check; result=encode_application_message(candidate, config, check); if (!result.ok()) return result;
        decoded_message=std::move(v); break;
    }
    case transport::Operation::BeginTransferAck: {
        BeginTransferAck v; std::uint8_t state{};
        if (!ids() || !in.u32(v.chunk_size) || !in.u64(v.total_chunks) || !in.u8(state) || !valid_state(state)) return invalid("truncated or malformed BEGIN_TRANSFER_ACK");
        if (v.chunk_size == 0 || v.chunk_size > config.max_chunk_bytes || v.total_chunks == 0 || v.total_chunks > config.max_chunks_per_transfer) return invalid("invalid BEGIN_TRANSFER_ACK fields");
        v.transfer_id=transfer; v.file_id=file; v.status=static_cast<TransferState>(state); decoded_message=std::move(v); break;
    }
    case transport::Operation::ChunkData: {
        ChunkData v; std::string hash;
        if (!ids() || !in.u64(v.chunk_index) || !in.u64(v.offset) || !in.u32(v.payload_length) || v.payload_length == 0 || v.payload_length > config.max_chunk_bytes || !in.string(hash, 64) || !valid_sha256(hash) || in.remaining() != v.payload_length || !in.raw(v.payload_length, v.payload)) return invalid("truncated or malformed CHUNK_DATA");
        v.transfer_id=transfer; v.file_id=file; v.expected_sha256=std::move(hash); decoded_message=std::move(v); break;
    }
    case transport::Operation::ChunkAck: {
        ChunkAck v; std::uint8_t accepted{}; std::uint16_t error{};
        if (!ids() || !in.u64(v.chunk_index) || !in.u8(accepted) || accepted > 1 || !in.u16(error)) return invalid("truncated or malformed CHUNK_ACK");
        v.transfer_id=transfer; v.file_id=file; v.accepted=accepted != 0; v.error_code=static_cast<common::ErrorCode>(error);
        if ((v.accepted && error != 0) || (!v.accepted && !valid_error(v.error_code))) return invalid("invalid CHUNK_ACK status");
        decoded_message=std::move(v); break;
    }
    case transport::Operation::FinalizeTransfer: {
        FinalizeTransfer v; if (!ids()) return invalid("truncated FINALIZE_TRANSFER"); v.transfer_id=transfer; v.file_id=file; decoded_message=std::move(v); break;
    }
    case transport::Operation::FinalizeTransferAck: {
        FinalizeTransferAck v; std::uint8_t final{};
        if (!ids() || !in.u8(final) || final > 1 || !in.u64(v.missing_chunk_count)) return invalid("truncated or malformed FINALIZE_TRANSFER_ACK");
        if ((final != 0 && v.missing_chunk_count != 0) || (final == 0 && v.missing_chunk_count == 0)) return invalid("invalid FINALIZE_TRANSFER_ACK status");
        v.transfer_id=transfer; v.file_id=file; v.finalized=final != 0; decoded_message=std::move(v); break;
    }
    case transport::Operation::AbortTransfer: {
        AbortTransfer v; if (!ids()) return invalid("truncated ABORT_TRANSFER"); v.transfer_id=transfer; v.file_id=file; decoded_message=std::move(v); break;
    }
    case transport::Operation::AbortTransferAck: {
        AbortTransferAck v; std::uint8_t removed{};
        if (!ids() || !in.u8(removed) || removed > 1) return invalid("truncated or malformed ABORT_TRANSFER_ACK");
        v.transfer_id=transfer; v.file_id=file; v.removed=removed != 0; decoded_message=std::move(v); break;
    }
    case transport::Operation::TransferError: {
        TransferError v; std::uint16_t code{}; if (!in.u16(code) || !in.string(v.message, std::numeric_limits<std::uint16_t>::max()) || !valid_error(static_cast<common::ErrorCode>(code)) || !valid_utf8(v.message)) return invalid("truncated or malformed TRANSFER_ERROR"); v.error_code=static_cast<common::ErrorCode>(code); decoded_message=std::move(v); break;
    }
    default: return invalid("opcode is not an application message");
    }
    result = require_done(in);
    if (!result.ok()) return result;
    message = std::move(decoded_message);
    return {};
}

} // namespace relay::transfer
