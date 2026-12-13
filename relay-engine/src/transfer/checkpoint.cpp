#include "relay/transfer/checkpoint.hpp"

#include <algorithm>
#include <limits>
#include <new>
#include <string_view>
#include <utility>

namespace relay::transfer {
namespace {

constexpr std::uint16_t kCheckpointVersion = 1;
constexpr std::size_t kMaximumStringBytes = 64;
// Worst-case fixed fields include both optional 64-byte SHA-256 strings.
// The serialized header is 261 bytes before any chunk receipts.
constexpr std::size_t kFixedMaximumBytes = 261;
constexpr std::size_t kReceiptBytes = 86;

common::EngineError checkpoint_error(std::string message) {
    return {common::ErrorCode::StorageError, std::move(message)};
}

bool same_digest(const std::string_view left, const std::string_view right) noexcept {
    if (left.size() != right.size()) return false;
    for (std::size_t index = 0; index < left.size(); ++index) {
        const auto lower = [](const char value) {
            return value >= 'A' && value <= 'F' ? static_cast<char>(value - 'A' + 'a') : value;
        };
        if (lower(left[index]) != lower(right[index])) return false;
    }
    return true;
}

std::uint32_t crc32(const std::span<const std::byte> bytes) noexcept {
    std::uint32_t crc = 0xffffffffU;
    for (const auto value : bytes) {
        crc ^= static_cast<std::uint8_t>(value);
        for (int bit = 0; bit < 8; ++bit)
            crc = (crc >> 1U) ^ (0xedb88320U & (0U - (crc & 1U)));
    }
    return ~crc;
}

class Writer {
public:
    void u8(const std::uint8_t value) { bytes_.push_back(static_cast<std::byte>(value)); }
    void u16(const std::uint16_t value) {
        u8(static_cast<std::uint8_t>(value >> 8U)); u8(static_cast<std::uint8_t>(value));
    }
    void u32(const std::uint32_t value) {
        for (int shift = 24; shift >= 0; shift -= 8) u8(static_cast<std::uint8_t>(value >> shift));
    }
    void u64(const std::uint64_t value) {
        for (int shift = 56; shift >= 0; shift -= 8) u8(static_cast<std::uint8_t>(value >> shift));
    }
    void string(const std::string_view value) {
        u16(static_cast<std::uint16_t>(value.size()));
        for (const char c : value) u8(static_cast<std::uint8_t>(static_cast<unsigned char>(c)));
    }
    void raw(const std::string_view value) {
        for (const char c : value) u8(static_cast<std::uint8_t>(static_cast<unsigned char>(c)));
    }
    void raw(const std::span<const std::byte> value) { bytes_.insert(bytes_.end(), value.begin(), value.end()); }
    [[nodiscard]] std::span<const std::byte> view() const { return bytes_; }
    [[nodiscard]] std::vector<std::byte> take() { return std::move(bytes_); }
private:
    std::vector<std::byte> bytes_;
};

class Reader {
public:
    explicit Reader(const std::span<const std::byte> bytes) : bytes_(bytes) {}
    bool u8(std::uint8_t& value) {
        if (position_ >= bytes_.size()) return false;
        value = static_cast<std::uint8_t>(bytes_[position_++]); return true;
    }
    bool u16(std::uint16_t& value) {
        std::uint8_t a{}, b{};
        if (!u8(a) || !u8(b)) return false;
        value = static_cast<std::uint16_t>((static_cast<std::uint16_t>(a) << 8U) | b); return true;
    }
    bool u32(std::uint32_t& value) {
        value = 0;
        for (int i = 0; i < 4; ++i) { std::uint8_t b{}; if (!u8(b)) return false; value = (value << 8U) | b; }
        return true;
    }
    bool u64(std::uint64_t& value) {
        value = 0;
        for (int i = 0; i < 8; ++i) { std::uint8_t b{}; if (!u8(b)) return false; value = (value << 8U) | b; }
        return true;
    }
    bool string(std::string& value, const std::size_t limit = kMaximumStringBytes) {
        std::uint16_t length{};
        if (!u16(length) || length > limit || remaining() < length) return false;
        value.clear(); value.reserve(length);
        for (std::uint16_t i = 0; i < length; ++i) {
            std::uint8_t c{}; if (!u8(c)) return false;
            value.push_back(static_cast<char>(c));
        }
        return true;
    }
    bool raw(std::string& value, const std::size_t length) {
        if (remaining() < length) return false;
        value.clear(); value.reserve(length);
        for (std::size_t i = 0; i < length; ++i) {
            std::uint8_t c{}; if (!u8(c)) return false;
            value.push_back(static_cast<char>(c));
        }
        return true;
    }
    [[nodiscard]] std::size_t remaining() const noexcept { return bytes_.size() - position_; }
private:
    std::span<const std::byte> bytes_;
    std::size_t position_{};
};

bool valid_state(const TransferState state) {
    return state == TransferState::Created || state == TransferState::Receiving ||
           state == TransferState::ReadyToFinalize || state == TransferState::Finalized ||
           state == TransferState::Failed || state == TransferState::Releasing;
}

common::EngineError validate_checkpoint(const TransferCheckpoint& checkpoint,
                                        const engine::EngineConfig& config) {
    std::vector<std::byte> validation;
    const auto begin_error = encode_application_message(checkpoint.metadata, config, validation);
    if (!begin_error.ok()) return checkpoint_error("checkpoint transfer metadata is invalid");
    if (!valid_state(checkpoint.state) || checkpoint.created_unix_ms == 0 ||
        checkpoint.last_activity_unix_ms < checkpoint.created_unix_ms ||
        checkpoint.chunks.size() > config.max_chunks_per_transfer)
        return checkpoint_error("checkpoint state, timestamps, or receipt count are invalid");
    if (checkpoint.metadata.expected_sha256 && !valid_sha256(*checkpoint.metadata.expected_sha256))
        return checkpoint_error("checkpoint whole-file digest is invalid");
    if (checkpoint.finalized_sha256 && !valid_sha256(*checkpoint.finalized_sha256))
        return checkpoint_error("checkpoint finalized digest is invalid");
    const bool finalized_checkpoint = checkpoint.state == TransferState::Finalized || checkpoint.state == TransferState::Releasing;
    if (finalized_checkpoint != checkpoint.finalized_sha256.has_value())
        return checkpoint_error("checkpoint finalized state and digest disagree");
    if (finalized_checkpoint && checkpoint.metadata.expected_sha256 &&
        !same_digest(*checkpoint.metadata.expected_sha256, *checkpoint.finalized_sha256))
        return checkpoint_error("finalized checkpoint digest disagrees with expected whole-file digest");
    if ((checkpoint.state == TransferState::Created && !checkpoint.chunks.empty()) ||
        (checkpoint.state == TransferState::Receiving &&
            (checkpoint.chunks.empty() || checkpoint.chunks.size() >= checkpoint.metadata.total_chunks)) ||
        (checkpoint.state == TransferState::ReadyToFinalize &&
            checkpoint.chunks.size() != checkpoint.metadata.total_chunks) ||
        ((finalized_checkpoint || checkpoint.state == TransferState::Failed) &&
            !checkpoint.chunks.empty()))
        return checkpoint_error("checkpoint state does not agree with its accepted chunk set");

    std::uint64_t previous = 0;
    bool first = true;
    for (const auto& chunk : checkpoint.chunks) {
        if ((!first && chunk.index <= previous) || chunk.index >= checkpoint.metadata.total_chunks ||
            chunk.index > (checkpoint.metadata.file_size - 1) / checkpoint.metadata.chunk_size)
            return checkpoint_error("checkpoint contains duplicate or out-of-range chunk indexes");
        const auto expected_offset = chunk.index * static_cast<std::uint64_t>(checkpoint.metadata.chunk_size);
        const auto expected_length = std::min<std::uint64_t>(checkpoint.metadata.chunk_size,
            checkpoint.metadata.file_size - expected_offset);
        if (chunk.offset != expected_offset || chunk.length != expected_length ||
            !valid_sha256(chunk.sha256))
            return checkpoint_error("checkpoint contains inconsistent chunk geometry or digest");
        previous = chunk.index;
        first = false;
    }
    return {};
}

} // namespace

std::size_t maximum_checkpoint_size(const std::uint64_t max_chunks) noexcept {
    constexpr auto kAbsolute = 64U * 1024U * 1024U;
    if (max_chunks > (kAbsolute - kFixedMaximumBytes) / kReceiptBytes) return kAbsolute;
    return kFixedMaximumBytes + static_cast<std::size_t>(max_chunks) * kReceiptBytes;
}

common::EngineError encode_checkpoint(
    const TransferCheckpoint& checkpoint, const engine::EngineConfig& config,
    std::vector<std::byte>& encoded) {
    try {
    const auto valid = validate_checkpoint(checkpoint, config);
    if (!valid.ok()) return valid;
    Writer writer;
    writer.raw("RLYC");
    writer.u16(kCheckpointVersion);
    writer.string(checkpoint.metadata.transfer_id);
    writer.string(checkpoint.metadata.file_id);
    writer.u64(checkpoint.metadata.file_size);
    writer.u32(checkpoint.metadata.chunk_size);
    writer.u64(checkpoint.metadata.total_chunks);
    writer.u8(static_cast<std::uint8_t>(checkpoint.state));
    writer.u8(checkpoint.metadata.expected_sha256 ? 1U : 0U);
    if (checkpoint.metadata.expected_sha256) writer.string(*checkpoint.metadata.expected_sha256);
    writer.u8(checkpoint.finalized_sha256 ? 1U : 0U);
    if (checkpoint.finalized_sha256) writer.string(*checkpoint.finalized_sha256);
    writer.u64(checkpoint.created_unix_ms);
    writer.u64(checkpoint.last_activity_unix_ms);
    writer.u32(static_cast<std::uint32_t>(checkpoint.chunks.size()));
    for (const auto& chunk : checkpoint.chunks) {
        writer.u64(chunk.index); writer.u64(chunk.offset); writer.u32(chunk.length); writer.string(chunk.sha256);
    }
    writer.u32(crc32(writer.view()));
    encoded = writer.take();
    return {};
    } catch (const std::bad_alloc&) {
        return checkpoint_error("unable to allocate bounded encoded checkpoint");
    }
}

common::EngineError decode_checkpoint(
    const std::span<const std::byte> encoded, const engine::EngineConfig& config,
    TransferCheckpoint& checkpoint) {
    try {
    if (encoded.size() < 12 || encoded.size() > maximum_checkpoint_size(config.max_chunks_per_transfer))
        return checkpoint_error("checkpoint size is outside the allowed bounds");
    const auto content = encoded.first(encoded.size() - 4);
    Reader checksum_reader{encoded.last(4)};
    std::uint32_t expected_crc{};
    if (!checksum_reader.u32(expected_crc) || crc32(content) != expected_crc)
        return checkpoint_error("checkpoint checksum does not match");
    Reader reader{content};
    std::string magic;
    std::uint16_t version{};
    if (!reader.raw(magic, 4) || magic != "RLYC" || !reader.u16(version) || version != kCheckpointVersion)
        return checkpoint_error("checkpoint magic or version is unsupported");

    TransferCheckpoint decoded;
    std::uint8_t state{}, has_whole_hash{}, has_final_hash{};
    if (!reader.string(decoded.metadata.transfer_id, 36) || !reader.string(decoded.metadata.file_id, 36) ||
        !reader.u64(decoded.metadata.file_size) || !reader.u32(decoded.metadata.chunk_size) ||
        !reader.u64(decoded.metadata.total_chunks) || !reader.u8(state) ||
        !reader.u8(has_whole_hash) || has_whole_hash > 1)
        return checkpoint_error("checkpoint metadata is truncated or malformed");
    if (has_whole_hash != 0) {
        std::string value;
        if (!reader.string(value, 64)) return checkpoint_error("checkpoint whole-file digest is truncated");
        decoded.metadata.expected_sha256 = std::move(value);
    }
    if (!reader.u8(has_final_hash) || has_final_hash > 1)
        return checkpoint_error("checkpoint finalized digest flag is malformed");
    if (has_final_hash != 0) {
        std::string value;
        if (!reader.string(value, 64)) return checkpoint_error("checkpoint finalized digest is truncated");
        decoded.finalized_sha256 = std::move(value);
    }
    if (!reader.u64(decoded.created_unix_ms) || !reader.u64(decoded.last_activity_unix_ms))
        return checkpoint_error("checkpoint timestamps are truncated");
    std::uint32_t count{};
    if (!reader.u32(count) || count > config.max_chunks_per_transfer ||
        count > maximum_checkpoint_size(config.max_chunks_per_transfer) / kReceiptBytes)
        return checkpoint_error("checkpoint receipt count exceeds the configured limit");
    try { decoded.chunks.reserve(count); }
    catch (const std::bad_alloc&) { return checkpoint_error("unable to allocate bounded checkpoint receipt list"); }
    for (std::uint32_t i = 0; i < count; ++i) {
        CheckpointChunk chunk;
        if (!reader.u64(chunk.index) || !reader.u64(chunk.offset) || !reader.u32(chunk.length) ||
            !reader.string(chunk.sha256, 64))
            return checkpoint_error("checkpoint receipt is truncated or malformed");
        decoded.chunks.push_back(std::move(chunk));
    }
    if (reader.remaining() != 0) return checkpoint_error("checkpoint has trailing or unsupported fields");
    decoded.state = static_cast<TransferState>(state);
    const auto valid = validate_checkpoint(decoded, config);
    if (!valid.ok()) return valid;
    checkpoint = std::move(decoded);
    return {};
    } catch (const std::bad_alloc&) {
        return checkpoint_error("unable to allocate bounded decoded checkpoint");
    }
}

} // namespace relay::transfer
