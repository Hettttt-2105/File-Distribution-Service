#include "relay/common/version.hpp"
#include "relay/engine/config.hpp"
#include "relay/engine/engine.hpp"
#include "relay/transfer/chunk.hpp"
#include "relay/transfer/protocol.hpp"
#include "relay/transfer/session.hpp"
#include "relay/storage/local_storage.hpp"
#include "relay/transport/frame.hpp"
#include "relay/transport/tcp_client.hpp"
#include "relay/transport/tcp_server.hpp"
#include "relay/transport/tcp_socket.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace {

int failures = 0;
int checks = 0;

void check(const bool condition, const std::string& description) {
    ++checks;
    if (!condition) {
        ++failures;
        std::cerr << "FAIL: " << description << '\n';
    }
}

void report_error(const std::string& description, const relay::common::EngineError& error) {
    if (!error.ok()) {
        std::cerr << "DETAIL: " << description << ": "
                  << relay::common::to_string(error.code) << ": " << error.message << '\n';
    }
}

class TempDirectory {
public:
    TempDirectory() {
        const auto unique = std::chrono::steady_clock::now().time_since_epoch().count();
        path_ = std::filesystem::temp_directory_path() / ("relay-engine-test-" + std::to_string(unique));
        std::error_code ignored;
        std::filesystem::remove_all(path_, ignored);
    }
    ~TempDirectory() {
        std::error_code ignored;
        std::filesystem::remove_all(path_, ignored);
    }
    const std::filesystem::path& path() const { return path_; }
private:
    std::filesystem::path path_;
};

class CountingStorage final : public relay::storage::IStorage {
public:
    explicit CountingStorage(std::filesystem::path root) : inner_(std::move(root)) {}
    relay::common::EngineError create_staging_file(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::uint64_t size) override {
        return inner_.create_staging_file(transfer, file, size);
    }
    relay::common::EngineError write_at(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::uint64_t offset, std::span<const std::byte> bytes) override {
        ++write_count;
        return inner_.write_at(transfer, file, offset, bytes);
    }
    relay::common::EngineError sync_file(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file) override { return inner_.sync_file(transfer, file); }
    relay::common::EngineError sha256_file(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::string& digest) override {
        return inner_.sha256_file(transfer, file, digest);
    }
    std::filesystem::path staging_path(const std::string& transfer, const std::string& file) const {
        return inner_.staging_path(transfer, file);
    }
    std::size_t write_count{0};
private:
    relay::storage::LocalStorage inner_;
};

std::vector<std::byte> bytes_from(std::string_view text) {
    const auto bytes = std::as_bytes(std::span{text.data(), text.size()});
    return {bytes.begin(), bytes.end()};
}

std::string read_file(const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    return {std::istreambuf_iterator<char>{input}, std::istreambuf_iterator<char>{}};
}

void test_config_defaults() {
    const relay::engine::EngineConfig config;
    check(config.worker_threads == 4, "default worker count is four");
    check(config.max_frame_bytes == 8U * 1024U * 1024U, "default frame limit is 8 MiB");
    check(config.max_transfer_sessions == 8, "default in-memory session cap is eight");
    check(config.max_total_staging_bytes == 10ULL * 1024ULL * 1024ULL * 1024ULL,
          "default aggregate staging limit is 10 GiB");
    check(config.validate().ok(), "default configuration validates");
}

void test_invalid_config() {
    auto config = relay::engine::EngineConfig{};
    config.worker_threads = 0;
    check(config.validate().code == relay::common::ErrorCode::InvalidConfiguration,
          "zero worker count is rejected");

    config = relay::engine::EngineConfig{};
    config.max_frame_bytes = 512;
    check(config.validate().code == relay::common::ErrorCode::InvalidConfiguration,
          "frame limit below minimum is rejected");

    config = relay::engine::EngineConfig{};
    config.host = "0.0.0.0";
    check(config.validate().code == relay::common::ErrorCode::InvalidConfiguration,
          "non-loopback bind address is rejected");

    config = relay::engine::EngineConfig{};
    config.max_payload_bytes = 162;
    check(config.validate().code == relay::common::ErrorCode::InvalidConfiguration,
          "payload limit too small for chunk metadata is rejected");
    config.max_payload_bytes = 163;
    config.max_chunk_bytes = 1;
    check(config.validate().ok(), "minimum structured error payload limit is accepted");
    config.max_total_staging_bytes = config.max_file_bytes - 1;
    check(config.validate().code == relay::common::ErrorCode::InvalidConfiguration,
          "aggregate staging limit cannot be smaller than the per-file maximum");
    config = relay::engine::EngineConfig{};
    config.max_transfer_sessions = 64;
    check(config.validate().code == relay::common::ErrorCode::InvalidConfiguration,
          "session and chunk limits cannot exceed the bounded total receipt budget");
}

void test_version_metadata() {
    check(relay::common::kEngineName == "Relay Engine", "engine name metadata is available");
    check(relay::common::kEngineVersion == "0.1.0", "engine version metadata is available");
}

void test_engine_lifecycle() {
    relay::engine::Engine engine;
    check(engine.state() == relay::engine::EngineState::Created, "engine begins in created state");
    check(engine.start().ok(), "engine starts with valid configuration");
    check(engine.state() == relay::engine::EngineState::Running, "engine enters running state");
    engine.stop();
    check(engine.state() == relay::engine::EngineState::Stopped, "engine stops cleanly");
    check(engine.start().code == relay::common::ErrorCode::InvalidState,
          "stopped engine cannot be started again");
}

void test_chunk_metadata() {
    const std::string digest(64, 'a');
    relay::transfer::ChunkMetadata chunk{
        .index = 1,
        .offset = 4U * 1024U * 1024U,
        .size = 1024,
        .expected_sha256 = digest,
    };
    check(relay::transfer::validate_chunk_metadata(chunk, 8U * 1024U * 1024U, 4U * 1024U * 1024U).ok(),
          "valid chunk metadata is accepted");

    chunk.size = 0;
    check(!relay::transfer::validate_chunk_metadata(chunk, 8U * 1024U * 1024U, 4U * 1024U * 1024U).ok(),
          "empty chunks are rejected");

    chunk.size = 2048;
    chunk.offset = 8U * 1024U * 1024U - 1024;
    check(!relay::transfer::validate_chunk_metadata(chunk, 8U * 1024U * 1024U, 4U * 1024U * 1024U).ok(),
          "chunk range extending beyond the file is rejected");

    chunk.offset = 0;
    chunk.expected_sha256 = "not-a-digest";
    check(!relay::transfer::validate_chunk_metadata(chunk, 8U * 1024U * 1024U, 4U * 1024U * 1024U).ok(),
          "malformed digest metadata is rejected");
}

void test_frame_codec() {
    relay::transport::Frame frame;
    frame.request_id = 0x01020304U;
    frame.operation = relay::transport::Operation::Ping;
    frame.payload = {std::byte{0x11}, std::byte{0x22}};

    std::vector<std::byte> encoded;
    const auto encode_error = relay::transport::encode_frame(frame, 1024, encoded);
    check(encode_error.ok(), "frame encoder accepts a valid frame");
    check(encoded.size() == relay::transport::kFrameHeaderSize + 2, "frame has a 14-byte header and payload");
    if (encoded.size() >= relay::transport::kFrameHeaderSize + 2) {
        check(encoded[0] == std::byte{'R'} && encoded[1] == std::byte{'L'} &&
                  encoded[2] == std::byte{'Y'} && encoded[3] == std::byte{'1'},
              "frame magic is RLY1");
        check(encoded[4] == std::byte{0x01}, "protocol version is encoded");
        check(encoded[5] == std::byte{0x01}, "PING opcode is encoded");
        check(encoded[6] == std::byte{0x01} && encoded[7] == std::byte{0x02} &&
                  encoded[8] == std::byte{0x03} && encoded[9] == std::byte{0x04},
              "request ID uses big-endian encoding");
        check(encoded[10] == std::byte{0} && encoded[11] == std::byte{0} &&
                  encoded[12] == std::byte{0} && encoded[13] == std::byte{2},
              "payload length uses big-endian encoding");
    }

    relay::transport::Frame decoded;
    check(relay::transport::decode_frame(encoded, 1024, decoded).ok(), "valid frame decodes");
    check(decoded.request_id == frame.request_id, "request ID survives frame round trip");
    check(decoded.operation == relay::transport::Operation::Ping, "opcode survives frame round trip");
    check(decoded.payload == frame.payload, "payload survives frame round trip");

    auto malformed = encoded;
    malformed[0] = std::byte{'X'};
    check(!relay::transport::decode_frame(malformed, 1024, decoded).ok(), "invalid magic is rejected");

    malformed = encoded;
    malformed[4] = std::byte{0x02};
    check(!relay::transport::decode_frame(malformed, 1024, decoded).ok(), "unsupported version is rejected");

    malformed = encoded;
    malformed[5] = std::byte{0xff};
    check(!relay::transport::decode_frame(malformed, 1024, decoded).ok(), "invalid opcode is rejected");

    check(!relay::transport::encode_frame(frame, 1, malformed).ok(), "oversized payload is rejected on encode");
    std::array<std::byte, relay::transport::kFrameHeaderSize> oversized_header{};
    std::copy_n(encoded.begin(), relay::transport::kFrameHeaderSize, oversized_header.begin());
    oversized_header[13] = std::byte{2};
    relay::transport::FrameHeader parsed_header;
    check(!relay::transport::decode_frame_header(oversized_header, 1, parsed_header).ok(),
          "oversized payload length is rejected before payload allocation");

    check(!relay::transport::decode_frame(std::span<const std::byte>{encoded}.first(13), 1024, decoded).ok(),
          "truncated header is rejected");
    check(!relay::transport::decode_frame(std::span<const std::byte>{encoded}.first(encoded.size() - 1), 1024, decoded).ok(),
          "truncated payload is rejected");

    relay::transport::Frame empty_frame;
    empty_frame.request_id = 99;
    std::vector<std::byte> empty_encoded;
    check(relay::transport::encode_frame(empty_frame, 1024, empty_encoded).ok(), "empty payload encodes");
    check(relay::transport::decode_frame(empty_encoded, 1024, decoded).ok() && decoded.payload.empty(),
          "empty payload decodes");

    const auto error_frame = relay::transport::make_error_frame(
        17, relay::common::ErrorCode::ProtocolError, "bad frame");
    std::vector<std::byte> error_encoded;
    check(relay::transport::encode_frame(error_frame, 1024, error_encoded).ok(), "structured error encodes");
    check(relay::transport::decode_frame(error_encoded, 1024, decoded).ok(), "structured error decodes");
    check(decoded.request_id == 17 && decoded.error_code == relay::common::ErrorCode::ProtocolError,
          "structured error retains request ID and code");
}

const std::string kTransferId = "123e4567-e89b-12d3-a456-426614174000";
const std::string kFileId = "123e4567-e89b-12d3-a456-426614174001";
const std::string kHash = std::string(64, 'a');

void test_application_serialization() {
    const auto config = relay::engine::EngineConfig{};
    using namespace relay::transfer;
    const std::vector<ApplicationMessage> messages{
        BeginTransfer{kTransferId, kFileId, 9, 4, 3, kHash},
        BeginTransfer{kTransferId, kFileId, 9, 4, 3, std::nullopt},
        BeginTransferAck{kTransferId, kFileId, 4, 3, TransferState::Receiving},
        ChunkData{kTransferId, kFileId, 1, 4, 4, kHash, std::vector<std::byte>(4, std::byte{0x5a})},
        ChunkAck{kTransferId, kFileId, 1, false, relay::common::ErrorCode::Conflict},
        FinalizeTransfer{kTransferId, kFileId},
        FinalizeTransferAck{kTransferId, kFileId, false, 1},
        TransferError{relay::common::ErrorCode::ProtocolError, "bad message"},
        TransferError{relay::common::ErrorCode::ProtocolError, ""},
        ChunkData{kTransferId, kFileId, 0, 0,
                  static_cast<std::uint32_t>(config.max_chunk_bytes), kHash,
                  std::vector<std::byte>(config.max_chunk_bytes, std::byte{0x77})},
    };
    for (const auto& original : messages) {
        std::vector<std::byte> encoded;
        auto error = encode_application_message(original, config, encoded);
        check(error.ok(), "application message encodes");
        ApplicationMessage decoded;
        error = decode_application_message(opcode_for(original), encoded, config, decoded);
        check(error.ok(), "application message decodes");
        check(decoded.index() == original.index(), "application opcode selects the matching message type");
        auto truncated = encoded;
        if (!truncated.empty()) truncated.pop_back();
        check(!decode_application_message(opcode_for(original), truncated, config, decoded).ok(),
              "truncated application message is rejected");
    }

    std::vector<std::byte> begin_bytes;
    check(encode_application_message(messages.front(), config, begin_bytes).ok(), "BEGIN_TRANSFER encodes for byte-order check");
    check(begin_bytes[0] == std::byte{0} && begin_bytes[1] == std::byte{36},
          "identifier lengths are explicitly Big Endian");
    check(begin_bytes[2] == std::byte{'1'} && begin_bytes[38] == std::byte{0} && begin_bytes[39] == std::byte{36},
          "BEGIN_TRANSFER encodes length-prefixed identifiers in order");
    check(begin_bytes[76] == std::byte{0} && begin_bytes[77] == std::byte{0} &&
              begin_bytes[78] == std::byte{0} && begin_bytes[79] == std::byte{0} &&
              begin_bytes[80] == std::byte{0} && begin_bytes[81] == std::byte{0} &&
              begin_bytes[82] == std::byte{0} && begin_bytes[83] == std::byte{9},
          "file size uses Big Endian encoding");
    check(begin_bytes[84] == std::byte{0} && begin_bytes[85] == std::byte{0} &&
              begin_bytes[86] == std::byte{0} && begin_bytes[87] == std::byte{4},
          "chunk size uses Big Endian encoding");

    auto bad_id = BeginTransfer{"../bad", kFileId, 1, 1, 1, std::nullopt};
    std::vector<std::byte> out;
    check(!encode_application_message(bad_id, config, out).ok(), "invalid identifiers are rejected");
    auto overflow_limits = config;
    overflow_limits.max_file_bytes = std::numeric_limits<std::uint64_t>::max();
    overflow_limits.max_chunks_per_transfer = std::numeric_limits<std::uint64_t>::max();
    auto overflow_begin = BeginTransfer{kTransferId, kFileId, std::numeric_limits<std::uint64_t>::max(), 2,
                                        std::numeric_limits<std::uint64_t>::max(), std::nullopt};
    check(!encode_application_message(overflow_begin, overflow_limits, out).ok(),
          "chunk-count arithmetic rejects overflow-shaped metadata");
    ApplicationMessage unknown;
    check(!decode_application_message(static_cast<relay::transport::Operation>(0x7f), {}, config,
                                      unknown).ok(), "unknown application opcode is rejected");
    auto bad_chunk = ChunkData{kTransferId, kFileId, 0, 0, 2, kHash, {std::byte{1}}};
    check(!encode_application_message(bad_chunk, config, out).ok(), "payload length mismatch is rejected");
    ChunkData one_chunk{kTransferId, kFileId, 0, 0, 1, kHash, {std::byte{1}}};
    check(encode_application_message(one_chunk, config, out).ok(), "chunk encoding is valid before malformed-length test");
    out[95] = std::byte{2};
    ApplicationMessage malformed;
    check(!decode_application_message(relay::transport::Operation::ChunkData, out, config, malformed).ok(),
          "declared chunk payload length must match supplied bytes");
    TransferError invalid_utf8{relay::common::ErrorCode::ProtocolError, std::string("\xc0\xaf", 2)};
    check(!encode_application_message(invalid_utf8, config, out).ok(), "invalid UTF-8 error message is rejected");
    TransferError long_error{relay::common::ErrorCode::ProtocolError, std::string(5000, 'x')};
    TransferError maximum_error{relay::common::ErrorCode::ProtocolError,
                                std::string(std::numeric_limits<std::uint16_t>::max(), 'm')};
    check(encode_application_message(maximum_error, config, out).ok() && out.size() == 65539,
          "maximum length-prefixed message string is encoded");
    ApplicationMessage maximum_decoded;
    check(decode_application_message(relay::transport::Operation::TransferError, out, config, maximum_decoded).ok() &&
              std::get<TransferError>(maximum_decoded).message.size() == std::numeric_limits<std::uint16_t>::max(),
          "maximum length-prefixed message string is decoded");
    auto small_config = config;
    small_config.max_payload_bytes = 512;
    small_config.max_chunk_bytes = 352;
    check(encode_application_message(long_error, small_config, out).ok() && out.size() == small_config.max_payload_bytes,
          "maximum application error message is truncated to the configured payload limit");
}

void test_transfer_state_and_validation() {
    using namespace relay::transfer;
    auto config = relay::engine::EngineConfig{};
    config.max_file_bytes = 100;
    config.max_chunk_bytes = 8;
    config.max_chunks_per_transfer = 16;
    config.max_transfer_sessions = 4;
    TransferSessionStore store{config};
    ApplicationMessage response;
    BeginTransfer begin{kTransferId, kFileId, 10, 4, 3, std::nullopt};
    check(store.handle(begin, response).ok() && std::holds_alternative<BeginTransferAck>(response), "valid transfer is created");
    check(store.state(kTransferId) == TransferState::Created, "new transfer starts CREATED");
    auto invalid_begin = begin; invalid_begin.chunk_size = 0;
    check(!store.handle(invalid_begin, response).ok(), "zero chunk size is rejected");
    invalid_begin = begin; invalid_begin.total_chunks = 2;
    check(!store.handle(invalid_begin, response).ok(), "incorrect total chunk count is rejected");
    invalid_begin = begin; invalid_begin.file_size = std::numeric_limits<std::uint64_t>::max();
    check(!store.handle(invalid_begin, response).ok(), "oversized file size is rejected without overflow");
    invalid_begin = begin; invalid_begin.chunk_size = static_cast<std::uint32_t>(config.max_chunk_bytes + 1);
    check(!store.handle(invalid_begin, response).ok(), "chunk size above configured maximum is rejected");

    auto make_chunk = [&](std::uint64_t index, std::uint64_t offset, std::uint32_t length) {
        std::vector<std::byte> bytes(length, std::byte{0x11});
        std::string digest;
        check(relay::storage::sha256_bytes(bytes, digest).ok(), "test chunk SHA-256 is calculated");
        return ChunkData{kTransferId, kFileId, index, offset, length, std::move(digest), std::move(bytes)};
    };
    auto missing = store.handle(FinalizeTransfer{kTransferId, kFileId}, response);
    check(!missing.ok() && std::get<FinalizeTransferAck>(response).missing_chunk_count == 3,
          "finalization reports missing chunks");
    auto wrong_offset = make_chunk(0, 1, 4);
    check(!store.handle(wrong_offset, response).ok(), "incorrect chunk offset is rejected");
    auto wrong_length = make_chunk(1, 4, 3);
    check(!store.handle(wrong_length, response).ok(), "incorrect chunk length is rejected");
    wrong_length = make_chunk(2, 8, 1);
    check(!store.handle(wrong_length, response).ok(), "incorrect final chunk length is rejected");
    auto bad_index = make_chunk(3, 12, 0);
    check(!store.handle(bad_index, response).ok(), "out-of-range index and empty chunk are rejected");
    bad_index = make_chunk(3, 12, 2);
    check(!store.handle(bad_index, response).ok(), "out-of-range chunk index is rejected");
    check(store.handle(make_chunk(0, 0, 4), response).ok(), "first chunk is accepted");
    check(store.state(kTransferId) == TransferState::Receiving, "first accepted chunk enters RECEIVING");
    check(!store.handle(make_chunk(0, 1, 4), response).ok(), "duplicate with changed offset is rejected");
    check(!store.handle(make_chunk(0, 0, 3), response).ok(), "duplicate with changed length is rejected");
    check(store.handle(make_chunk(0, 0, 4), response).ok() && std::get<ChunkAck>(response).accepted,
          "identical duplicate chunk is idempotently accepted");
    check(store.handle(make_chunk(1, 4, 4), response).ok(), "middle chunk is accepted");
    check(store.handle(make_chunk(2, 8, 2), response).ok(), "short final chunk is accepted");
    check(store.state(kTransferId) == TransferState::ReadyToFinalize, "complete transfer enters READY_TO_FINALIZE");
    check(store.handle(FinalizeTransfer{kTransferId, kFileId}, response).ok() && std::get<FinalizeTransferAck>(response).finalized,
          "complete transfer finalizes");
    check(store.state(kTransferId) == TransferState::Finalized, "finalized state is recorded");
    check(!store.handle(make_chunk(0, 0, 4), response).ok(), "chunk after finalization is rejected");

    auto second_config = config;
    TransferSessionStore conflict_store{second_config};
    const std::string conflict_id = "123e4567-e89b-12d3-a456-426614174002";
    BeginTransfer conflict_begin{conflict_id, kFileId, 4, 4, 1, std::nullopt};
    check(conflict_store.handle(conflict_begin, response).ok(), "second transfer for duplicate conflict test starts");
    std::vector<std::byte> original_bytes(4);
    std::string original_hash;
    check(relay::storage::sha256_bytes(original_bytes, original_hash).ok(), "conflict test chunk hash is calculated");
    ChunkData original{conflict_id, kFileId, 0, 0, 4, original_hash, original_bytes};
    check(conflict_store.handle(original, response).ok(), "initial chunk metadata is accepted");
    original.payload[0] = std::byte{1};
    check(relay::storage::sha256_bytes(original.payload, original.expected_sha256).ok(), "conflicting duplicate hash is calculated");
    check(!conflict_store.handle(original, response).ok(), "duplicate with changed expected hash is rejected");
    check(conflict_store.state(conflict_id) == TransferState::Failed, "conflicting duplicate moves transfer to FAILED");
    check(!conflict_store.handle(FinalizeTransfer{conflict_id, kFileId}, response).ok(), "failed transfer cannot finalize");

    auto capped_config = config;
    capped_config.max_transfer_sessions = 1;
    TransferSessionStore capped{capped_config};
    const std::string cap_id = "123e4567-e89b-12d3-a456-426614174003";
    check(capped.handle(BeginTransfer{cap_id, kFileId, 4, 4, 1, std::nullopt}, response).ok(), "session limit test creates first session");
    check(capped.handle(BeginTransfer{conflict_id, kFileId, 4, 4, 1, std::nullopt}, response).code == relay::common::ErrorCode::ResourceExhausted,
          "maximum in-memory session count is enforced");

    auto byte_cap_config = config;
    byte_cap_config.max_total_staging_bytes = 8;
    TransferSessionStore byte_capped{byte_cap_config};
    check(byte_capped.handle(BeginTransfer{cap_id, kFileId, 8, 4, 2, std::nullopt}, response).ok(),
          "aggregate staging quota accepts transfer within limit");
    const std::string over_cap_id = "123e4567-e89b-12d3-a456-426614174004";
    check(byte_capped.handle(BeginTransfer{over_cap_id, kFileId, 1, 1, 1, std::nullopt}, response).code ==
              relay::common::ErrorCode::ResourceExhausted,
          "aggregate staging quota rejects transfers that exceed the configured total");
}

void test_storage_engine() {
    using namespace relay::transfer;
    TempDirectory temporary;
    auto config = relay::engine::EngineConfig{};
    config.storage_root = temporary.path().string();
    CountingStorage storage{temporary.path()};
    TransferSessionStore store{config, &storage};
    ApplicationMessage response;
    const std::string content = "abcdefghZ";
    const auto whole_bytes = bytes_from(content);
    std::string whole_hash;
    check(relay::storage::sha256_bytes(whole_bytes, whole_hash).ok(), "whole-file SHA-256 is calculated");
    BeginTransfer begin{kTransferId, kFileId, content.size(), 4, 3, whole_hash};
    check(store.handle(begin, response).ok(), "storage-backed transfer creates a staging file");
    check(std::filesystem::file_size(storage.staging_path(kTransferId, kFileId)) == content.size(),
          "staging file is created at the declared size");

    const auto make_file_chunk = [&](std::uint64_t index, std::uint64_t offset, std::size_t length) {
        auto bytes = std::span<const std::byte>{whole_bytes}.subspan(static_cast<std::size_t>(offset), length);
        std::string digest;
        check(relay::storage::sha256_bytes(bytes, digest).ok(), "chunk SHA-256 is calculated");
        return ChunkData{kTransferId, kFileId, index, offset, static_cast<std::uint32_t>(length),
                         std::move(digest), {bytes.begin(), bytes.end()}};
    };
    auto wrong_hash_chunk = make_file_chunk(0, 0, 4);
    wrong_hash_chunk.expected_sha256 = std::string(64, '0');
    check(store.handle(wrong_hash_chunk, response).code == relay::common::ErrorCode::IntegrityError,
          "chunk with incorrect SHA-256 is rejected");
    check(store.state(kTransferId) == TransferState::Created && storage.write_count == 0,
          "hash failure neither accepts nor writes a chunk");

    auto middle = make_file_chunk(1, 4, 4);
    check(store.handle(middle, response).ok(), "out-of-order middle chunk writes at its offset");
    const auto writes_after_middle = storage.write_count;
    check(store.handle(middle, response).ok() && storage.write_count == writes_after_middle,
          "identical chunk retry is acknowledged without a duplicate disk write");
    auto conflicting_content = middle;
    conflicting_content.payload[0] = std::byte{'x'};
    check(store.handle(conflicting_content, response).code == relay::common::ErrorCode::IntegrityError,
          "changed retry content fails the advertised chunk hash");

    check(store.handle(make_file_chunk(0, 0, 4), response).ok(), "first chunk writes at offset zero");
    check(store.handle(make_file_chunk(2, 8, 1), response).ok(), "short final chunk writes at its offset");
    check(store.handle(FinalizeTransfer{kTransferId, kFileId}, response).ok(),
          "whole-file SHA-256 verifies before finalization");
    check(read_file(storage.staging_path(kTransferId, kFileId)) == content,
          "positioned writes reconstruct the exact file contents");

    const std::string bad_whole_transfer = "123e4567-e89b-12d3-a456-426614174020";
    const std::string bad_whole_file = "123e4567-e89b-12d3-a456-426614174021";
    BeginTransfer bad_whole{bad_whole_transfer, bad_whole_file, 1, 1, 1, std::string(64, '0')};
    check(store.handle(bad_whole, response).ok(), "whole-file mismatch session is created");
    auto final_byte = bytes_from("q");
    std::string final_byte_hash;
    check(relay::storage::sha256_bytes(final_byte, final_byte_hash).ok(), "single-byte chunk hash is calculated");
    check(store.handle(ChunkData{bad_whole_transfer, bad_whole_file, 0, 0, 1, final_byte_hash, final_byte}, response).ok(),
          "whole-file mismatch chunk is accepted after its chunk hash matches");
    check(store.handle(FinalizeTransfer{bad_whole_transfer, bad_whole_file}, response).code == relay::common::ErrorCode::IntegrityError &&
              store.state(bad_whole_transfer) == TransferState::Failed,
          "whole-file digest mismatch fails finalization and marks the session FAILED");

    const auto range_error = storage.write_at(kTransferId, kFileId, std::numeric_limits<std::uint64_t>::max(), whole_bytes);
    check(range_error.code == relay::common::ErrorCode::InvalidArgument,
          "positioned write rejects overflow-shaped offset without wrapping");
#ifndef _WIN32
    TempDirectory symlink_root;
    TempDirectory outside;
    const std::string symlink_transfer = "123e4567-e89b-12d3-a456-426614174030";
    const auto staging = symlink_root.path() / "staging";
    std::filesystem::create_directories(staging);
    std::error_code link_error;
    std::filesystem::create_directory_symlink(outside.path(), staging / symlink_transfer, link_error);
    check(!link_error, "symlink race test creates a transfer-directory symlink");
    if (!link_error) {
        relay::storage::LocalStorage guarded{symlink_root.path()};
        const auto symlink_result = guarded.create_staging_file(symlink_transfer, kFileId, 1);
        check(!symlink_result.ok(), "storage refuses a symlinked transfer directory");
        check(std::filesystem::is_empty(outside.path()), "rejected symlink leaves outside directory untouched");
    }
#endif
}

relay::common::EngineError receive_test_frame(
    relay::transport::TcpSocket& socket,
    const std::size_t max_payload_bytes,
    const std::chrono::milliseconds timeout,
    relay::transport::Frame& frame) {
    std::array<std::byte, relay::transport::kFrameHeaderSize> raw_header{};
    const auto receive_header = socket.receive_exact(raw_header, timeout);
    if (!receive_header.ok()) {
        return receive_header;
    }

    relay::transport::FrameHeader header;
    const auto header_error = relay::transport::decode_frame_header(raw_header, max_payload_bytes, header);
    if (!header_error.ok()) {
        return header_error;
    }

    std::vector<std::byte> encoded(raw_header.begin(), raw_header.end());
    encoded.resize(relay::transport::kFrameHeaderSize + header.payload_size);
    if (header.payload_size > 0) {
        const auto receive_payload = socket.receive_exact(
            std::span<std::byte>{encoded}.subspan(relay::transport::kFrameHeaderSize), timeout);
        if (!receive_payload.ok()) {
            return receive_payload;
        }
    }
    return relay::transport::decode_frame(encoded, max_payload_bytes, frame);
}

void test_tcp_integration() {
    TempDirectory temporary;
    auto config = relay::engine::EngineConfig{};
    config.port = 0;
    config.io_timeout_ms = 250;
    config.storage_root = temporary.path().string();

    relay::transport::TcpServer server{config};
    const auto start_error = server.start();
    check(start_error.ok(), "TCP server binds to an available loopback port");
    if (!start_error.ok()) {
        return;
    }
    std::cerr << "DETAIL: integration server bound port " << server.bound_port() << '\n';
    auto client_config = config;
    client_config.port = server.bound_port();

    relay::common::EngineError server_error;
    std::thread server_thread([&server, &server_error] {
        server_error = server.run();
    });

    relay::transport::TcpClient client{client_config};
    const auto ping_error = client.ping(0x10203040U);
    report_error("PING", ping_error);
    check(ping_error.ok(), "TCP client receives PONG for PING");
    client.disconnect();

    relay::transport::SocketRuntime runtime;
    check(runtime.initialize().ok(), "socket runtime initializes for malformed-frame test");
    relay::transport::TcpSocket application_socket;
    const auto application_connect = application_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1});
    check(application_connect.ok(), "raw client connects for application-protocol integration");
    auto exchange_application = [&](const relay::transfer::ApplicationMessage& application_request,
                                    relay::transfer::ApplicationMessage& application_response) {
        relay::transport::Frame request;
        request.request_id = 900;
        request.operation = relay::transfer::opcode_for(application_request);
        auto error = relay::transfer::encode_application_message(application_request, config, request.payload);
        if (!error.ok()) return error;
        std::vector<std::byte> encoded_request;
        error = relay::transport::encode_frame(request, config.max_payload_bytes, encoded_request);
        if (!error.ok()) return error;
        error = application_socket.send_all(encoded_request, std::chrono::seconds{1});
        if (!error.ok()) return error;
        relay::transport::Frame received;
        error = receive_test_frame(application_socket, config.max_payload_bytes, std::chrono::seconds{1}, received);
        if (!error.ok()) return error;
        if (received.request_id != request.request_id)
            return relay::common::EngineError{relay::common::ErrorCode::ProtocolError, "application response request ID mismatch"};
        return relay::transfer::decode_application_message(received.operation, received.payload, config, application_response);
    };
    using namespace relay::transfer;
    ApplicationMessage app_response;
    const std::string app_transfer_id = "123e4567-e89b-12d3-a456-426614174010";
    const std::string app_file_id = "123e4567-e89b-12d3-a456-426614174011";
    auto app_error = exchange_application(BeginTransfer{app_transfer_id, app_file_id, 2, 1, 2, std::nullopt}, app_response);
    check(app_error.ok() && std::holds_alternative<BeginTransferAck>(app_response), "BEGIN_TRANSFER receives its acknowledgement");
    for (std::uint64_t index = 0; index < 2; ++index) {
        std::vector<std::byte> bytes{std::byte{0x44}};
        std::string digest;
        check(relay::storage::sha256_bytes(bytes, digest).ok(), "integration chunk hash is calculated");
        ChunkData chunk{app_transfer_id, app_file_id, index, index, 1, std::move(digest), std::move(bytes)};
        app_error = exchange_application(chunk, app_response);
        check(app_error.ok() && std::holds_alternative<ChunkAck>(app_response) && std::get<ChunkAck>(app_response).accepted,
              "CHUNK_DATA receives accepted CHUNK_ACK over TCP");
    }
    app_error = exchange_application(FinalizeTransfer{app_transfer_id, app_file_id}, app_response);
    check(app_error.ok() && std::holds_alternative<FinalizeTransferAck>(app_response) &&
              std::get<FinalizeTransferAck>(app_response).finalized,
          "FINALIZE_TRANSFER receives successful acknowledgement over TCP");
    relay::transport::Frame malformed_app;
    malformed_app.operation = relay::transport::Operation::BeginTransfer;
    malformed_app.payload = {std::byte{0}};
    bool all_rejections_framed = true;
    for (std::uint32_t attempt = 0; attempt < 8; ++attempt) {
        malformed_app.request_id = 901 + attempt;
        std::vector<std::byte> malformed_app_bytes;
        all_rejections_framed = all_rejections_framed &&
            relay::transport::encode_frame(malformed_app, config.max_payload_bytes, malformed_app_bytes).ok() &&
            application_socket.send_all(malformed_app_bytes, std::chrono::seconds{1}).ok();
        relay::transport::Frame app_error_frame;
        relay::transfer::ApplicationMessage app_error_message;
        const auto app_error_received = receive_test_frame(
            application_socket, config.max_payload_bytes, std::chrono::seconds{1}, app_error_frame);
        all_rejections_framed = all_rejections_framed && app_error_received.ok() &&
            app_error_frame.request_id == malformed_app.request_id &&
            app_error_frame.operation == relay::transport::Operation::TransferError &&
            relay::transfer::decode_application_message(app_error_frame.operation, app_error_frame.payload,
                                                          config, app_error_message).ok() &&
            std::holds_alternative<relay::transfer::TransferError>(app_error_message) &&
            std::get<relay::transfer::TransferError>(app_error_message).error_code == relay::common::ErrorCode::ProtocolError;
    }
    check(all_rejections_framed, "repeated malformed application messages receive bounded structured errors");
    std::array<std::byte, 1> after_error_limit{};
    check(application_socket.receive_exact(after_error_limit, std::chrono::seconds{1}).code == relay::common::ErrorCode::Disconnected,
          "server closes a client after the consecutive invalid-message limit");
    application_socket.close();
    relay::transport::TcpSocket raw_socket;
    const auto unsupported_connect = raw_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1});
    report_error("unsupported-opcode connect", unsupported_connect);
    check(unsupported_connect.ok(),
          "raw TCP client connects for unsupported-opcode test");
    relay::transport::Frame unsupported;
    unsupported.request_id = 31;
    unsupported.operation = relay::transport::Operation::Pong;
    std::vector<std::byte> unsupported_bytes;
    check(relay::transport::encode_frame(unsupported, config.max_payload_bytes, unsupported_bytes).ok(),
          "unsupported request frame encodes");
    check(raw_socket.send_all(unsupported_bytes, std::chrono::seconds{1}).ok(), "unsupported request sends");
    relay::transport::Frame response;
    check(receive_test_frame(raw_socket, config.max_payload_bytes, std::chrono::seconds{1}, response).ok(),
          "server returns structured error for unsupported request opcode");
    check(response.operation == relay::transport::Operation::Error &&
              response.request_id == unsupported.request_id,
          "unsupported-opcode error preserves request ID");
    raw_socket.close();

    relay::transport::TcpSocket malformed_socket;
    const auto malformed_connect = malformed_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1});
    report_error("malformed-frame connect", malformed_connect);
    check(malformed_connect.ok(),
          "raw TCP client connects for malformed-frame test");
    relay::transport::Frame ping;
    ping.operation = relay::transport::Operation::Ping;
    std::vector<std::byte> malformed_bytes;
    check(relay::transport::encode_frame(ping, config.max_payload_bytes, malformed_bytes).ok(),
          "test frame encodes before deliberate corruption");
    malformed_bytes[0] = std::byte{'X'};
    check(malformed_socket.send_all(malformed_bytes, std::chrono::seconds{1}).ok(),
          "malformed frame is delivered to server");
    response = {};
    check(receive_test_frame(malformed_socket, config.max_payload_bytes, std::chrono::seconds{1}, response).ok(),
          "server rejects malformed magic with an error frame");
    check(response.operation == relay::transport::Operation::Error &&
              response.error_code == relay::common::ErrorCode::ProtocolError,
          "malformed frame produces a protocol error");
    malformed_socket.close();

    relay::transport::TcpSocket timeout_socket;
    const auto timeout_connect = timeout_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1});
    report_error("timeout-test connect", timeout_connect);
    check(timeout_connect.ok(),
          "raw TCP client connects for timeout test");
    check(timeout_socket.send_all(std::span<const std::byte>{malformed_bytes}.first(5), std::chrono::seconds{1}).ok(),
          "partial header is sent for timeout test");
    response = {};
    check(receive_test_frame(timeout_socket, config.max_payload_bytes, std::chrono::seconds{2}, response).ok(),
          "server returns a bounded I/O timeout error");
    check(response.operation == relay::transport::Operation::Error &&
              response.error_code == relay::common::ErrorCode::Timeout,
          "partial-frame timeout has timeout error code");
    timeout_socket.close();

    relay::transport::TcpSocket slow_frame_socket;
    const auto slow_connect = slow_frame_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1});
    check(slow_connect.ok(), "raw TCP client connects for whole-frame deadline test");
    relay::transport::Frame slow_frame;
    slow_frame.operation = relay::transport::Operation::Ping;
    slow_frame.payload.resize(8, std::byte{0x2a});
    std::vector<std::byte> slow_frame_bytes;
    check(relay::transport::encode_frame(slow_frame, config.max_payload_bytes, slow_frame_bytes).ok(),
          "slow test frame encodes");
    const auto slow_start = std::chrono::steady_clock::now();
    check(slow_frame_socket.send_all(
              std::span<const std::byte>{slow_frame_bytes}.first(relay::transport::kFrameHeaderSize),
              std::chrono::seconds{1}).ok(),
          "slow test sends complete frame header");
    std::this_thread::sleep_for(std::chrono::milliseconds{150});
    check(slow_frame_socket.send_all(
              std::span<const std::byte>{slow_frame_bytes}.subspan(relay::transport::kFrameHeaderSize, 1),
              std::chrono::seconds{1}).ok(),
          "slow test sends a partial payload");
    response = {};
    const auto slow_response = receive_test_frame(
        slow_frame_socket, config.max_payload_bytes, std::chrono::seconds{1}, response);
    const auto slow_elapsed = std::chrono::steady_clock::now() - slow_start;
    check(slow_response.ok() && response.operation == relay::transport::Operation::Error &&
              response.error_code == relay::common::ErrorCode::Timeout,
          "whole-frame deadline returns timeout for a stalled payload");
    check(slow_elapsed < std::chrono::milliseconds{400},
          "payload timeout does not restart after the header");
    slow_frame_socket.close();

    relay::transport::SocketRuntime disconnect_runtime;
    check(disconnect_runtime.initialize().ok(), "socket runtime initializes for disconnect test");
    relay::transport::TcpSocket disconnect_socket;
    const auto disconnect_connect = disconnect_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1});
    report_error("disconnect-test connect", disconnect_connect);
    check(disconnect_connect.ok(),
          "client connects before graceful disconnect");
    disconnect_socket.shutdown();
    disconnect_socket.close();

    relay::transport::TcpClient shutdown_client{client_config};
    const auto shutdown_error = shutdown_client.request_shutdown(0xaabbccddU);
    report_error("SHUTDOWN", shutdown_error);
    check(shutdown_error.ok(), "server acknowledges graceful shutdown request");
    shutdown_client.disconnect();
    server.stop();
    server_thread.join();
    report_error("server run loop", server_error);
    check(server_error.ok(), "server run loop exits without error");
    check(!server.is_running(), "server running state clears after shutdown");

    auto stop_config = config;
    stop_config.port = 0;
    stop_config.max_payload_bytes = 163;
    stop_config.max_chunk_bytes = 1;
    relay::transport::TcpServer stop_server{stop_config};
    check(stop_server.start().ok(), "separate server starts for stop-during-I/O test");
    relay::common::EngineError stop_server_error;
    std::thread stop_server_thread([&stop_server, &stop_server_error] {
        stop_server_error = stop_server.run();
    });
    relay::transport::TcpSocket bounded_error_socket;
    const auto bounded_error_connect = bounded_error_socket.connect(
        "127.0.0.1", stop_server.bound_port(), std::chrono::seconds{1});
    check(bounded_error_connect.ok(), "client connects to minimum-payload server");
    relay::transport::Frame unsupported_minimum;
    unsupported_minimum.operation = relay::transport::Operation::Pong;
    std::vector<std::byte> unsupported_minimum_bytes;
    check(relay::transport::encode_frame(unsupported_minimum, stop_config.max_payload_bytes,
                                         unsupported_minimum_bytes).ok(),
          "unsupported request encodes under minimum error payload limit");
    check(bounded_error_socket.send_all(unsupported_minimum_bytes, std::chrono::seconds{1}).ok(),
          "unsupported request reaches minimum-payload server");
    relay::transport::Frame bounded_error_response;
    const auto bounded_error_received = receive_test_frame(
        bounded_error_socket, stop_config.max_payload_bytes, std::chrono::seconds{1}, bounded_error_response);
    check(bounded_error_received.ok() && bounded_error_response.operation == relay::transport::Operation::Error &&
              bounded_error_response.error_code == relay::common::ErrorCode::ProtocolError &&
              !bounded_error_response.payload.empty(),
          "minimum-payload server returns a structured error with a bounded message");
    bounded_error_socket.close();
    relay::transport::TcpSocket stalled_socket;
    const auto stalled_connect = stalled_socket.connect("127.0.0.1", stop_server.bound_port(), std::chrono::seconds{1});
    check(stalled_connect.ok(), "client connects before stop-during-I/O test");
    std::array<std::byte, 5> partial_header{};
    check(stalled_socket.send_all(partial_header, std::chrono::seconds{1}).ok(),
          "partial header stalls the server in client I/O");
    std::this_thread::sleep_for(std::chrono::milliseconds{25});
    const auto stop_start = std::chrono::steady_clock::now();
    stop_server.stop();
    stop_server_thread.join();
    const auto stop_elapsed = std::chrono::steady_clock::now() - stop_start;
    check(stop_server_error.ok(), "server stop during client I/O exits cleanly");
    check(stop_elapsed < std::chrono::milliseconds{500}, "stop interrupts a stalled client read promptly");
    stalled_socket.close();
}

} // namespace

int main(const int argc, char* argv[]) {
    test_config_defaults();
    test_invalid_config();
    test_version_metadata();
    test_engine_lifecycle();
    test_chunk_metadata();
    test_frame_codec();
    test_application_serialization();
    test_transfer_state_and_validation();
    test_storage_engine();

    if (argc == 2 && std::string{argv[1]} == "--integration") {
        test_tcp_integration();
    } else if (argc != 1) {
        std::cerr << "Unknown test argument\n";
        return 2;
    }

    if (failures != 0) {
        std::cerr << failures << " of " << checks << " checks failed\n";
        return 1;
    }

    std::cout << checks << " checks passed\n";
    return 0;
}
