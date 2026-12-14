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
#include <cctype>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <filesystem>
#include <fstream>
#include <limits>
#include <mutex>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <aclapi.h>
#else
#include <sys/stat.h>
#include <unistd.h>
#endif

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

relay::common::EngineError receive_test_frame(
    relay::transport::TcpSocket& socket, std::size_t max_payload_bytes,
    std::chrono::milliseconds timeout, relay::transport::Frame& frame);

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
        if (fail_create) return {relay::common::ErrorCode::StorageError, "injected create failure"};
        return inner_.create_staging_file(transfer, file, size);
    }
    relay::common::EngineError open_staging_file(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::uint64_t size, bool allow_resize) override {
        return inner_.open_staging_file(transfer, file, size, allow_resize);
    }
    relay::common::EngineError write_checkpoint(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::span<const std::byte> bytes) override {
        if (fail_checkpoint_before_write &&
            (fail_checkpoint_transfer_id.empty() || transfer == fail_checkpoint_transfer_id))
            return {relay::common::ErrorCode::StorageError, "injected checkpoint failure before commit"};
        const auto result = inner_.write_checkpoint(transfer, file, bytes);
        if (result.ok() && fail_checkpoint_after_write) {
            fail_checkpoint_after_write = false;
            return {relay::common::ErrorCode::StorageError, "injected lost response after checkpoint commit"};
        }
        return result;
    }
    relay::common::EngineError list_checkpoints(std::size_t max_count,
        std::vector<relay::storage::CheckpointRef>& checkpoints) override {
        return inner_.list_checkpoints(max_count, checkpoints);
    }
    relay::common::EngineError list_staging_files(std::size_t max_count,
        std::vector<relay::storage::CheckpointRef>& files) override {
        return inner_.list_staging_files(max_count, files);
    }
    relay::common::EngineError read_checkpoint(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::size_t max_bytes, std::vector<std::byte>& bytes) override {
        return inner_.read_checkpoint(transfer, file, max_bytes, bytes);
    }
    relay::common::EngineError remove_checkpoint(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file) override {
        if (fail_checkpoint_remove) return {relay::common::ErrorCode::StorageError, "injected checkpoint removal failure"};
        return inner_.remove_checkpoint(transfer, file);
    }
    relay::common::EngineError write_at(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::uint64_t offset, std::span<const std::byte> bytes) override {
        {
            std::unique_lock lock{block_mutex};
            if (block_write) {
                write_entered = true;
                block_cv.notify_all();
                block_cv.wait(lock, [&] { return release_write; });
            }
        }
        ++write_count;
        return inner_.write_at(transfer, file, offset, bytes);
    }
    relay::common::EngineError sync_file(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file) override {
        if (fail_sync) return {relay::common::ErrorCode::StorageError, "injected file sync failure"};
        return inner_.sync_file(transfer, file);
    }
    relay::common::EngineError read_at(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::uint64_t offset, std::span<std::byte> bytes) override {
        if (corrupt_before_read) {
            corrupt_before_read = false;
            const std::array<std::byte, 1> replacement{std::byte{'X'}};
            const auto write = inner_.write_at(transfer, file, offset, replacement);
            if (!write.ok()) return write;
            const auto sync = inner_.sync_file(transfer, file);
            if (!sync.ok()) return sync;
        }
        return inner_.read_at(transfer, file, offset, bytes);
    }
    relay::common::EngineError remove_staging_file(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file) override {
        if (fail_remove) return {relay::common::ErrorCode::StorageError, "injected remove failure"};
        return inner_.remove_staging_file(transfer, file);
    }
    relay::common::EngineError sha256_file(const relay::storage::TransferId& transfer,
        const relay::storage::FileId& file, std::string& digest) override {
        return inner_.sha256_file(transfer, file, digest);
    }
    std::filesystem::path staging_path(const std::string& transfer, const std::string& file) const {
        return inner_.staging_path(transfer, file);
    }
    std::filesystem::path checkpoint_path(const std::string& transfer, const std::string& file) const {
        return inner_.checkpoint_path(transfer, file);
    }
    std::size_t write_count{0};
    bool fail_create{false};
    bool fail_sync{false};
    bool fail_checkpoint_before_write{false};
    bool fail_checkpoint_after_write{false};
    std::string fail_checkpoint_transfer_id;
    bool fail_checkpoint_remove{false};
    bool corrupt_before_read{false};
    bool fail_remove{false};
    std::mutex block_mutex;
    std::condition_variable block_cv;
    bool block_write{false};
    bool write_entered{false};
    bool release_write{false};
private:
    relay::storage::LocalStorage inner_;
};

std::vector<std::byte> bytes_from(std::string_view text) {
    const auto bytes = std::as_bytes(std::span{text.data(), text.size()});
    return {bytes.begin(), bytes.end()};
}

void test_config_defaults() {
    const relay::engine::EngineConfig config;
    check(config.worker_threads == 4, "default worker count is four");
    check(config.max_frame_bytes == 8U * 1024U * 1024U, "default frame limit is 8 MiB");
    check(config.max_file_bytes == 2ULL * 1024ULL * 1024ULL * 1024ULL,
          "default per-file limit is 2 GiB");
    check(config.max_file_bytes == 2ULL * 1024ULL * 1024ULL * 1024ULL,
          "default per-file limit is 2 GiB");
    check(config.max_transfer_sessions == 8, "default in-memory session cap is eight");
    check(config.max_total_staging_bytes == 10ULL * 1024ULL * 1024ULL * 1024ULL,
          "default aggregate staging limit is 10 GiB");
    check(config.max_staged_files == 4096 && config.session_inactivity_timeout_ms > 0,
          "staged-file count and inactivity limits have bounded defaults");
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
    config.session_inactivity_timeout_ms = 0;
    check(config.validate().code == relay::common::ErrorCode::InvalidConfiguration,
          "zero inactivity timeout is rejected");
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

    relay::transport::Frame export_frame;
    export_frame.protocol_version = relay::transport::kAuthenticatedProtocolVersion;
    export_frame.operation = relay::transport::Operation::ExportRequest;
    export_frame.request_id = 77;
    export_frame.payload = {std::byte{1}};
    check(relay::transport::encode_frame(export_frame, 1024, encoded).ok() &&
              relay::transport::decode_frame(encoded, 1024, decoded).ok() &&
              decoded.operation == relay::transport::Operation::ExportRequest && decoded.request_id == 77,
          "authenticated export opcode is accepted by frame serialization");

    auto malformed = encoded;
    malformed[0] = std::byte{'X'};
    check(!relay::transport::decode_frame(malformed, 1024, decoded).ok(), "invalid magic is rejected");

    malformed = encoded;
    malformed[4] = std::byte{0x03};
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
        AbortTransfer{kTransferId, kFileId},
        AbortTransferAck{kTransferId, kFileId, true},
        TransferStatusRequest{kTransferId},
        TransferStatusResponse{kTransferId, 0, 0, 0, 0, 0, 0},
        TransferStatusResponse{kTransferId, 2, 9, 4, 3, 1, 123456},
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
    std::vector<std::byte> status_payload;
    check(encode_application_message(TransferStatusRequest{kTransferId}, config, status_payload).ok() &&
              status_payload.size() == 38 && status_payload[0] == std::byte{0} && status_payload[1] == std::byte{36},
          "status request encodes exactly a Big Endian length-prefixed UUID");
    ApplicationMessage malformed_status;
    status_payload.back() = std::byte{'!'};
    check(!decode_application_message(relay::transport::Operation::TransferStatusRequest, status_payload, config, malformed_status).ok(),
          "status request rejects malformed UUIDs");
    check(!decode_application_message(relay::transport::Operation::TransferStatusResponse,
              std::vector<std::byte>(74, std::byte{0}), config, malformed_status).ok(),
          "status response rejects incorrect payload lengths");
    const TransferStatusResponse safe_status{kTransferId, 2, 9, 4, 3, 1, 123456};
    check(encode_application_message(safe_status, config, status_payload).ok() &&
              std::string{reinterpret_cast<const char*>(status_payload.data()), status_payload.size()}.find(config.storage_root) ==
                  std::string::npos,
          "serialized status response contains no configured filesystem path");
    check(!encode_application_message(TransferStatusResponse{kTransferId, 2, 8, 4, 2, 0, 123456}, config, status_payload).ok(),
          "RECEIVING status cannot claim zero accepted chunks");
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
    auto status = store.status(kTransferId);
    check(status && status->state == static_cast<std::uint8_t>(TransferState::Created) &&
              status->file_size == 10 && status->chunk_size == 4 && status->total_chunks == 3 &&
              status->accepted_chunks == 0 && status->last_activity_unix_ms > 0,
          "CREATED status reports durable metadata and no accepted chunks");
    check(!store.status("123e4567-e89b-12d3-a456-426614174099"), "unknown status lookup returns no invented session");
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
    status = store.status(kTransferId);
    check(status && status->state == static_cast<std::uint8_t>(TransferState::Receiving) && status->accepted_chunks == 1,
          "RECEIVING status reports the accepted chunk count");
    check(!store.handle(make_chunk(0, 1, 4), response).ok(), "duplicate with changed offset is rejected");
    check(!store.handle(make_chunk(0, 0, 3), response).ok(), "duplicate with changed length is rejected");
    check(store.handle(make_chunk(0, 0, 4), response).ok() && std::get<ChunkAck>(response).accepted,
          "identical duplicate chunk is idempotently accepted");
    check(store.handle(make_chunk(1, 4, 4), response).ok(), "middle chunk is accepted");
    check(store.handle(make_chunk(2, 8, 2), response).ok(), "short final chunk is accepted");
    check(store.state(kTransferId) == TransferState::ReadyToFinalize, "complete transfer enters READY_TO_FINALIZE");
    status = store.status(kTransferId);
    check(status && status->state == static_cast<std::uint8_t>(TransferState::ReadyToFinalize) && status->accepted_chunks == 3,
          "READY_TO_FINALIZE status reports all durable chunk receipts");
    check(store.handle(FinalizeTransfer{kTransferId, kFileId}, response).ok() && std::get<FinalizeTransferAck>(response).finalized,
          "complete transfer finalizes");
    check(store.state(kTransferId) == TransferState::Finalized, "finalized state is recorded");
    status = store.status(kTransferId);
    check(status && status->state == static_cast<std::uint8_t>(TransferState::Finalized) && status->accepted_chunks == 3,
          "FINALIZED status reports all verified chunks");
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
    const auto failed_status = conflict_store.status(conflict_id);
    check(failed_status && failed_status->state == static_cast<std::uint8_t>(TransferState::Failed) &&
              failed_status->accepted_chunks == 0,
          "FAILED status omits discarded chunk receipts while retaining session metadata");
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
    auto uppercase_begin = begin;
    std::transform(uppercase_begin.expected_sha256->begin(), uppercase_begin.expected_sha256->end(),
                   uppercase_begin.expected_sha256->begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    const auto begin_result = store.handle(uppercase_begin, response);
    check(begin_result.ok(), "storage-backed transfer creates a staging file");
    report_error("storage-backed BEGIN failed", begin_result);
    ExportMetadata premature_export;
    check(!store.begin_export(kTransferId, kFileId, premature_export).ok(),
          "export is rejected before the transfer is finalized");
    relay::common::EngineError duplicate_begin_result;
    if (begin_result.ok()) {
        duplicate_begin_result = store.handle(begin, response);
        check(duplicate_begin_result.ok(), "duplicate BEGIN metadata compares uppercase initial and lowercase retry SHA-256 without case sensitivity");
        report_error("duplicate BEGIN failed", duplicate_begin_result);
        std::error_code staging_stat_error;
        const auto staging_file = storage.staging_path(kTransferId, kFileId);
        const auto staged_size = std::filesystem::file_size(staging_file, staging_stat_error);
        check(!staging_stat_error && staged_size == content.size(),
              "staging file is created at the declared size (" + staging_file.string() +
                  (staging_stat_error ? "; " + staging_stat_error.message() : std::string{}) + ")");
    } else {
        std::cerr << "DETAIL: skipped duplicate BEGIN and file-size checks because initial storage-backed BEGIN failed\n";
    }
#ifdef _WIN32
    PSECURITY_DESCRIPTOR root_descriptor = nullptr;
    PACL root_dacl = nullptr;
    const DWORD acl_status = GetNamedSecurityInfoW(
        const_cast<LPWSTR>(temporary.path().c_str()), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
        nullptr, nullptr, &root_dacl, nullptr, &root_descriptor);
    SECURITY_DESCRIPTOR_CONTROL acl_control{};
    DWORD acl_revision = 0;
    const bool protected_acl = acl_status == ERROR_SUCCESS && root_dacl != nullptr && root_dacl->AceCount == 2 &&
        GetSecurityDescriptorControl(root_descriptor, &acl_control, &acl_revision) &&
        (acl_control & SE_DACL_PROTECTED) != 0;
    check(protected_acl, "Windows storage root receives a protected private DACL");

    HANDLE process_token = INVALID_HANDLE_VALUE;
    DWORD token_size = 0;
    (void)OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &process_token);
    (void)GetTokenInformation(process_token, TokenUser, nullptr, 0, &token_size);
    std::vector<std::byte> token_data(token_size);
    const bool token_ok = process_token != INVALID_HANDLE_VALUE && token_size != 0 &&
        GetTokenInformation(process_token, TokenUser, token_data.data(), token_size, &token_size);
    if (process_token != INVALID_HANDLE_VALUE) CloseHandle(process_token);
    const PSID engine_sid = token_ok ? reinterpret_cast<TOKEN_USER*>(token_data.data())->User.Sid : nullptr;
    SID_IDENTIFIER_AUTHORITY nt_authority = SECURITY_NT_AUTHORITY;
    PSID system_sid = nullptr;
    const bool system_sid_ok = AllocateAndInitializeSid(
        &nt_authority, 1, SECURITY_LOCAL_SYSTEM_RID, 0, 0, 0, 0, 0, 0, 0, &system_sid) != FALSE;
    const auto has_allow_mask = [](PACL acl, PSID sid, const DWORD required_mask) {
        if (acl == nullptr || sid == nullptr) return false;
        for (DWORD index = 0; index < acl->AceCount; ++index) {
            void* raw_ace = nullptr;
            if (!GetAce(acl, index, &raw_ace) || raw_ace == nullptr) continue;
            const auto* header = static_cast<const ACE_HEADER*>(raw_ace);
            if (header->AceType != ACCESS_ALLOWED_ACE_TYPE) continue;
            const auto* ace = static_cast<const ACCESS_ALLOWED_ACE*>(raw_ace);
            if ((ace->Mask & required_mask) == required_mask && EqualSid(const_cast<DWORD*>(&ace->SidStart), sid))
                return true;
        }
        return false;
    };
    const auto path_has_allow_mask = [&has_allow_mask](const std::filesystem::path& path, PSID sid, DWORD mask) {
        PSECURITY_DESCRIPTOR descriptor = nullptr;
        PACL dacl = nullptr;
        const DWORD status = GetNamedSecurityInfoW(
            const_cast<LPWSTR>(path.c_str()), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
            nullptr, nullptr, &dacl, nullptr, &descriptor);
        const bool allowed = status == ERROR_SUCCESS && has_allow_mask(dacl, sid, mask);
        if (descriptor != nullptr) LocalFree(descriptor);
        return allowed;
    };
    const auto path_has_protected_dacl = [](const std::filesystem::path& path) {
        PSECURITY_DESCRIPTOR descriptor = nullptr;
        PACL dacl = nullptr;
        const DWORD status = GetNamedSecurityInfoW(
            const_cast<LPWSTR>(path.c_str()), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
            nullptr, nullptr, &dacl, nullptr, &descriptor);
        (void)dacl;
        SECURITY_DESCRIPTOR_CONTROL control{};
        DWORD revision = 0;
        const bool protected_dacl = status == ERROR_SUCCESS && descriptor != nullptr &&
            GetSecurityDescriptorControl(descriptor, &control, &revision) &&
            (control & SE_DACL_PROTECTED) != 0;
        if (descriptor != nullptr) LocalFree(descriptor);
        return protected_dacl;
    };
    const bool root_can_create_transfer = acl_status == ERROR_SUCCESS &&
        has_allow_mask(root_dacl, engine_sid, FILE_ADD_SUBDIRECTORY);
    check(root_can_create_transfer, "Windows protected root DACL grants the engine SID permission to create transfer directories");

    const auto staging_directory = storage.staging_path(kTransferId, kFileId).parent_path().parent_path();
    check(path_has_protected_dacl(staging_directory),
          "Windows staging directory DACL is protected from parent inheritance");
    check(path_has_allow_mask(staging_directory, engine_sid, FILE_ADD_SUBDIRECTORY) && system_sid_ok &&
              path_has_allow_mask(staging_directory, system_sid, FILE_ADD_SUBDIRECTORY),
          "Windows protected staging DACL grants engine and SYSTEM permission to create transfer directories");

    PSECURITY_DESCRIPTOR transfer_descriptor = nullptr;
    PACL transfer_dacl = nullptr;
    const auto transfer_directory = storage.staging_path(kTransferId, kFileId).parent_path();
    const DWORD transfer_acl_status = GetNamedSecurityInfoW(
        const_cast<LPWSTR>(transfer_directory.c_str()), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
        nullptr, nullptr, &transfer_dacl, nullptr, &transfer_descriptor);
    const bool transfer_can_create_file = transfer_acl_status == ERROR_SUCCESS &&
        has_allow_mask(transfer_dacl, engine_sid, FILE_ADD_FILE) && system_sid_ok &&
        has_allow_mask(transfer_dacl, system_sid, FILE_ADD_FILE);
    std::error_code transfer_directory_error;
    const bool transfer_directory_exists = std::filesystem::exists(transfer_directory, transfer_directory_error);
    if (transfer_directory_exists && !transfer_directory_error) {
        check(path_has_protected_dacl(transfer_directory),
              "Windows transfer directory DACL is protected from parent inheritance");
        check(transfer_can_create_file, "Windows protected transfer DACL grants engine and SYSTEM file-creation access");
    } else
        std::cerr << "DETAIL: transfer directory was not created; its file-creation DACL could not be inspected\n";
    if (transfer_descriptor != nullptr) LocalFree(transfer_descriptor);
    if (system_sid != nullptr) FreeSid(system_sid);
    if (root_descriptor != nullptr) LocalFree(root_descriptor);
#endif
    if (!begin_result.ok() || !duplicate_begin_result.ok()) return;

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
    auto upper_case_retry = middle;
    std::transform(upper_case_retry.expected_sha256.begin(), upper_case_retry.expected_sha256.end(),
                   upper_case_retry.expected_sha256.begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    check(store.handle(upper_case_retry, response).ok(), "uppercase chunk digest is accepted and normalized in its receipt");
    std::vector<std::byte> middle_readback(4);
    check(storage.read_at(kTransferId, kFileId, 4, middle_readback).ok() && middle_readback == middle.payload,
          "positioned read returns exactly the requested stored range");
    const auto writes_after_middle = storage.write_count;
    check(store.handle(middle, response).ok() && storage.write_count == writes_after_middle,
          "lowercase duplicate chunk digest matches an uppercase receipt without rewriting disk data");
    check(store.handle(upper_case_retry, response).ok() && std::get<ChunkAck>(response).accepted &&
              storage.write_count == writes_after_middle,
          "uppercase duplicate digest remains idempotent after lowercase retry");
    auto conflicting_content = middle;
    conflicting_content.payload[0] = std::byte{'x'};
    check(store.handle(conflicting_content, response).code == relay::common::ErrorCode::IntegrityError,
          "changed retry content fails the advertised chunk hash");

    check(store.handle(make_file_chunk(0, 0, 4), response).ok(), "first chunk writes at offset zero");
    check(store.handle(make_file_chunk(2, 8, 1), response).ok(), "short final chunk writes at its offset");
    check(store.handle(FinalizeTransfer{kTransferId, kFileId}, response).ok(),
          "whole-file SHA-256 verifies before finalization");
    std::vector<std::byte> assembled(whole_bytes.size());
    check(storage.read_at(kTransferId, kFileId, 0, assembled).ok() && assembled == whole_bytes,
          "positioned writes reconstruct the exact file contents");
    const auto range_error = storage.write_at(kTransferId, kFileId, std::numeric_limits<std::uint64_t>::max(), whole_bytes);
    check(range_error.code == relay::common::ErrorCode::InvalidArgument,
          "positioned write rejects overflow-shaped offset without wrapping");
    ExportMetadata export_metadata;
    check(store.begin_export(kTransferId, kFileId, export_metadata).ok() && export_metadata.file_size == whole_bytes.size() &&
              export_metadata.sha256 == whole_hash,
          "finalized transfer export returns verified identity and metadata");
    bool released_during_export = false;
    check(!store.release_finalized(kTransferId, kFileId, released_during_export).ok() && !released_during_export,
          "active export lease prevents finalized artifact release");
    std::vector<std::byte> export_bytes(whole_bytes.size());
    check(store.read_export_chunk(kTransferId, kFileId, 0, export_bytes).ok() && export_bytes == whole_bytes,
          "export reads the exact finalized bytes through bounded positioned I/O");
    store.end_export(kTransferId, kFileId);
    bool released = false;
    check(store.release_finalized(kTransferId, kFileId, released).ok() && released,
          "finalized artifact release succeeds after export lease ends");
    bool repeated_release = false;
    check(store.release_finalized(kTransferId, kFileId, repeated_release).ok() && repeated_release,
          "repeated finalized artifact release is idempotent");

    const std::string release_transfer = "123e4567-e89b-12d3-a456-426614174060";
    const std::string release_file = "123e4567-e89b-12d3-a456-426614174061";
    TempDirectory release_root;
    auto release_config = relay::engine::EngineConfig{};
    release_config.storage_root = release_root.path().string();
    {
        CountingStorage release_storage{release_root.path()};
        TransferSessionStore release_store{release_config, &release_storage};
        auto release_bytes = bytes_from("release");
        std::string release_hash;
        check(relay::storage::sha256_bytes(release_bytes, release_hash).ok(), "release recovery digest is calculated");
        check(release_store.handle(BeginTransfer{release_transfer, release_file, 7, 7, 1, release_hash}, response).ok(),
              "release recovery session begins");
        check(release_store.handle(ChunkData{release_transfer, release_file, 0, 0, 7, release_hash, release_bytes}, response).ok() &&
              release_store.handle(FinalizeTransfer{release_transfer, release_file}, response).ok(),
              "release recovery session finalizes");
        release_storage.fail_remove = true;
        bool not_removed = false;
        check(!release_store.release_finalized(release_transfer, release_file, not_removed).ok() &&
                  release_store.state(release_transfer) == TransferState::Releasing,
              "failed physical deletion retains a durable RELEASING intent");
    }
    {
        CountingStorage recovered_storage{release_root.path()};
        TransferSessionStore recovered_store{release_config, &recovered_storage};
        check(recovered_store.recover().ok() && recovered_store.state(release_transfer) == TransferState::Releasing,
              "process recovery restores a pending finalized-artifact release");
        bool recovered_release = false;
        check(recovered_store.release_finalized(release_transfer, release_file, recovered_release).ok() && recovered_release &&
                  !std::filesystem::exists(recovered_storage.staging_path(release_transfer, release_file)),
              "recovered release removes only its associated artifact and checkpoint");
    }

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
    check(store.cleanup_inactive().ok() && !std::filesystem::exists(storage.staging_path(bad_whole_transfer, bad_whole_file)),
          "failed finalization cleanup removes its staging file before releasing accounting");

    const std::string corrupted_transfer = "123e4567-e89b-12d3-a456-426614174022";
    const std::string corrupted_file = "123e4567-e89b-12d3-a456-426614174023";
    BeginTransfer corrupted_begin{corrupted_transfer, corrupted_file, 4, 4, 1, std::nullopt};
    check(store.handle(corrupted_begin, response).ok(), "stored-byte corruption transfer begins");
    auto corrupted_bytes = bytes_from("safe");
    std::string corrupted_digest;
    check(relay::storage::sha256_bytes(corrupted_bytes, corrupted_digest).ok(), "stored-byte test digest is calculated");
    ChunkData corrupted_chunk{corrupted_transfer, corrupted_file, 0, 0, 4, corrupted_digest, corrupted_bytes};
    check(store.handle(corrupted_chunk, response).ok(), "stored-byte test chunk is initially accepted");
    storage.corrupt_before_read = true;
    check(store.handle(corrupted_chunk, response).code == relay::common::ErrorCode::IntegrityError &&
              store.state(corrupted_transfer) == TransferState::Failed,
          "duplicate retry reads and detects changed staged bytes, then fails the session");
    check(store.cleanup_inactive().ok() && !std::filesystem::exists(storage.staging_path(corrupted_transfer, corrupted_file)),
          "failed corrupted session cleanup removes its staging file");

#ifndef _WIN32
    TempDirectory symlink_root;
    TempDirectory outside;
    const std::string symlink_transfer = "123e4567-e89b-12d3-a456-426614174030";
    const auto staging = symlink_root.path() / "staging";
    std::filesystem::create_directories(staging);
    std::filesystem::permissions(symlink_root.path(), std::filesystem::perms::owner_all,
                                 std::filesystem::perm_options::replace);
    std::filesystem::permissions(staging, std::filesystem::perms::owner_all,
                                 std::filesystem::perm_options::replace);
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

void test_storage_root_lock() {
    TempDirectory temporary;
    const auto lock_path = temporary.path() / ".relay-engine.lock";
    {
        relay::storage::LocalStorage first{temporary.path()};
        const auto first_error = first.acquire_exclusive_root_lock();
        check(first_error.ok(), "first engine acquires the storage-root lock");
        relay::storage::LocalStorage second{temporary.path()};
        const auto second_error = second.acquire_exclusive_root_lock();
        check(!second_error.ok(), "second engine cannot acquire an already-owned storage root");
        TempDirectory independent_root;
        relay::storage::LocalStorage independent{independent_root.path()};
        check(independent.acquire_exclusive_root_lock().ok(), "different storage roots can be owned independently");
    }
    check(std::filesystem::exists(lock_path), "storage-root lock file remains after releasing ownership");
    relay::storage::LocalStorage next{temporary.path()};
    const auto reacquire_error = next.acquire_exclusive_root_lock();
    check(reacquire_error.ok(), "graceful object destruction releases storage-root ownership");
#ifdef _WIN32
    PSECURITY_DESCRIPTOR descriptor = nullptr;
    PACL dacl = nullptr;
    const DWORD acl_status = GetNamedSecurityInfoW(
        const_cast<LPWSTR>(lock_path.c_str()), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
        nullptr, nullptr, &dacl, nullptr, &descriptor);
    SECURITY_DESCRIPTOR_CONTROL control{};
    DWORD revision = 0;
    const bool lock_acl_protected = acl_status == ERROR_SUCCESS && descriptor != nullptr && dacl != nullptr &&
        GetSecurityDescriptorControl(descriptor, &control, &revision) &&
        (control & SE_DACL_PROTECTED) != 0 && dacl->AceCount == 2;
    check(lock_acl_protected, "Windows storage lock file has a protected private DACL");
    if (descriptor != nullptr) LocalFree(descriptor);
#endif
}

void test_authenticated_service() {
    TempDirectory temporary;
    auto config = relay::engine::EngineConfig{};
    config.port = 0;
    config.io_timeout_ms = 1000;
    config.authenticated_service_mode = true;
    config.storage_root = temporary.path().string();
    relay::transport::AuthenticationSecret secret{};
    secret.fill(std::byte{0x5a});
    relay::transport::TcpServer server{config, secret};
    const auto start_error = server.start();
    check(start_error.ok(), "authenticated service starts only with its startup secret");
    if (!start_error.ok()) return;
    relay::common::EngineError run_error;
    std::thread thread([&] { run_error = server.run(); });
    auto client_config = config;
    client_config.port = server.bound_port();
    auto unauthenticated_config = client_config;
    unauthenticated_config.authenticated_service_mode = false;
    relay::transport::TcpClient unauthenticated{unauthenticated_config};
    const auto unauthenticated_error = unauthenticated.ping();
    check(unauthenticated_error.code == relay::common::ErrorCode::Disconnected,
          "genuine engine closes a PING request sent before authentication");
    unauthenticated.disconnect();
    relay::transport::SocketRuntime unauth_status_runtime;
    check(unauth_status_runtime.initialize().ok(), "socket runtime initializes for unauthenticated status test");
    relay::transport::TcpSocket unauth_status_socket;
    check(unauth_status_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1}).ok(),
          "unauthenticated status client reaches the listener");
    relay::transfer::ApplicationMessage unauth_status_request =
        relay::transfer::TransferStatusRequest{"123e4567-e89b-12d3-a456-426614174099"};
    relay::transport::Frame unauth_status_frame;
    unauth_status_frame.protocol_version = relay::transport::kAuthenticatedProtocolVersion;
    unauth_status_frame.request_id = 80;
    unauth_status_frame.operation = relay::transfer::opcode_for(unauth_status_request);
    check(relay::transfer::encode_application_message(unauth_status_request, config, unauth_status_frame.payload).ok(),
          "unauthenticated status request is well-formed");
    std::vector<std::byte> unauth_status_bytes;
    check(relay::transport::encode_frame(unauth_status_frame, config.max_payload_bytes, unauth_status_bytes).ok() &&
              unauth_status_socket.send_all(unauth_status_bytes, std::chrono::seconds{1}).ok(),
          "unauthenticated status request is sent before authentication");
    std::array<std::byte, 1> unauth_status_reply{};
    check(unauth_status_socket.receive_exact(unauth_status_reply, std::chrono::seconds{1}).code ==
              relay::common::ErrorCode::Disconnected,
          "engine rejects TRANSFER_STATUS before mutual authentication");
    unauth_status_socket.close();
    relay::transport::AuthenticationSecret wrong_secret{};
    wrong_secret.fill(std::byte{0x5b});
    relay::transport::TcpClient impostor{client_config, wrong_secret};
    const auto impostor_error = impostor.ping();
    check(impostor_error.code == relay::common::ErrorCode::ProtocolError,
          "client with the wrong startup secret rejects the engine proof");
    impostor.disconnect();

    relay::transport::SocketRuntime auth_runtime;
    check(auth_runtime.initialize().ok(), "socket runtime initializes for replay test");
    relay::transport::AuthenticationNonce repeated_nonce{};
    repeated_nonce.fill(std::byte{0x31});
    const auto send_auth_init = [&](relay::transport::TcpSocket& socket) {
        relay::transport::Frame init;
        init.protocol_version = relay::transport::kAuthenticatedProtocolVersion;
        init.request_id = 77;
        init.operation = relay::transport::Operation::AuthInit;
        init.payload.assign(repeated_nonce.begin(), repeated_nonce.end());
        std::vector<std::byte> encoded;
        auto error = relay::transport::encode_frame(init, config.max_payload_bytes, encoded);
        if (!error.ok()) return error;
        return socket.send_all(encoded, std::chrono::seconds{1});
    };
    relay::transport::TcpSocket first_auth_socket;
    check(first_auth_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1}).ok(),
          "first replay-test connection is accepted");
    check(send_auth_init(first_auth_socket).ok(), "first AUTH_INIT with fresh nonce is sent");
    relay::transport::Frame challenge;
    const auto challenge_error = receive_test_frame(first_auth_socket, config.max_payload_bytes, std::chrono::seconds{1}, challenge);
    check(challenge_error.ok() && challenge.operation == relay::transport::Operation::AuthChallenge,
          "engine issues one challenge for a fresh nonce");
    relay::transport::Frame invalid_proof;
    invalid_proof.protocol_version = relay::transport::kAuthenticatedProtocolVersion;
    invalid_proof.request_id = 77;
    invalid_proof.operation = relay::transport::Operation::AuthProof;
    invalid_proof.payload.resize(32, std::byte{0});
    std::vector<std::byte> invalid_proof_bytes;
    const auto invalid_proof_encode = relay::transport::encode_frame(invalid_proof, config.max_payload_bytes, invalid_proof_bytes);
    check(invalid_proof_encode.ok(), "invalid AUTH_PROOF frame encodes for replay test");
    if (invalid_proof_encode.ok()) (void)first_auth_socket.send_all(invalid_proof_bytes, std::chrono::seconds{1});
    first_auth_socket.close();
    relay::transport::TcpSocket replay_socket;
    check(replay_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1}).ok(),
          "replay-test connection reaches the listener");
    check(send_auth_init(replay_socket).ok(), "replayed AUTH_INIT reaches the engine");
    relay::transport::Frame replay_response;
    const auto replay_error = receive_test_frame(replay_socket, config.max_payload_bytes, std::chrono::seconds{1}, replay_response);
    check(replay_error.code == relay::common::ErrorCode::Disconnected,
          "engine closes a replayed client nonce before issuing another challenge");
    replay_socket.close();

    relay::transport::TcpClient authenticated{client_config, secret};
    const auto ping_error = authenticated.ping();
    check(ping_error.ok(), "correct secret completes mutual authentication and PING");
    relay::transfer::TransferStatusResponse missing_status;
    const auto status_error = authenticated.get_transfer_status(
        "123e4567-e89b-12d3-a456-426614174099", missing_status, 99);
    check(status_error.ok() && missing_status.state == 0 &&
              missing_status.transfer_id == "123e4567-e89b-12d3-a456-426614174099",
          "authenticated TCP status request returns a correlated NOT_FOUND response");
    std::vector<std::unique_ptr<relay::transport::TcpClient>> held_connections;
    for (int index = 0; index < 3; ++index) {
        auto held = std::make_unique<relay::transport::TcpClient>(client_config, secret);
        const auto connected = held->connect();
        check(connected.ok(), "engine admits authenticated clients within its configured connection bound");
        held_connections.push_back(std::move(held));
    }
    relay::transport::TcpClient excess_connection{client_config, secret};
    const auto excess_error = excess_connection.connect();
    check(!excess_error.ok(), "engine rejects authenticated clients above the bounded worker connection limit");
    excess_connection.disconnect();
    for (auto& held : held_connections) held->disconnect();
    check(authenticated.ping(100).ok(), "engine remains usable after an authenticated status request");
    const auto shutdown_error = authenticated.request_shutdown();
    check(shutdown_error.ok(), "authenticated SHUTDOWN is accepted");
    authenticated.disconnect();
    thread.join();
    check(run_error.ok(), "authenticated service stops cleanly");

    auto missing_config = config;
    missing_config.port = 0;
    missing_config.storage_root = (temporary.path() / "missing-secret").string();
    relay::transport::TcpServer missing{missing_config};
    check(!missing.start().ok(), "authenticated service refuses startup without a secret");
}

void test_checkpoint_recovery() {
    using namespace relay::transfer;
    TempDirectory temporary;
    auto config = relay::engine::EngineConfig{};
    config.storage_root = temporary.path().string();
    config.session_inactivity_timeout_ms = 60000;
    TransferCheckpoint inconsistent_finalized;
    inconsistent_finalized.metadata = BeginTransfer{kTransferId, kFileId, 4, 4, 1, std::string(64, 'a')};
    inconsistent_finalized.state = TransferState::Finalized;
    inconsistent_finalized.finalized_sha256 = std::string(64, 'b');
    inconsistent_finalized.created_unix_ms = 1;
    inconsistent_finalized.last_activity_unix_ms = 1;
    std::vector<std::byte> encoded_checkpoint;
    check(!encode_checkpoint(inconsistent_finalized, config, encoded_checkpoint).ok(),
          "checkpoint encoder rejects finalized digest inconsistent with declared whole-file digest");
    const std::string transfer_id = "123e4567-e89b-12d3-a456-426614174060";
    const std::string file_id = "123e4567-e89b-12d3-a456-426614174061";
    const auto first = bytes_from("abcd");
    const auto second = bytes_from("EFGH");
    const auto make_chunk = [&](std::uint64_t index, std::uint64_t offset,
                                const std::vector<std::byte>& bytes) {
        std::string digest;
        check(relay::storage::sha256_bytes(bytes, digest).ok(), "recovery chunk digest is calculated");
        return ChunkData{transfer_id, file_id, index, offset,
            static_cast<std::uint32_t>(bytes.size()), digest, bytes};
    };
    ApplicationMessage response;
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{transfer_id, file_id, 8, 4, 2, std::nullopt}, response).ok(),
              "checkpoint test begins a storage-backed transfer");
        check(store.handle(make_chunk(0, 0, first), response).ok(),
              "first chunk checkpoint is committed before its ACK");
        std::ofstream interrupted(temporary.path() / "checkpoints" /
            (transfer_id + "_" + file_id + ".tmp"), std::ios::binary);
        interrupted << "incomplete replacement";
    }
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        check(recovered.recover().ok(), "startup restores a valid checkpoint and ignores an interrupted temporary replacement");
        check(recovered.state(transfer_id) == TransferState::Receiving,
              "recovered session restores its accepted-chunk state");
        const auto recovered_status = recovered.status(transfer_id);
        check(recovered_status && recovered_status->state == static_cast<std::uint8_t>(TransferState::Receiving) &&
                  recovered_status->accepted_chunks == 1,
              "status after restart reports only recovered durable receipts");
        const auto writes_before_retry = storage.write_count;
        check(recovered.handle(make_chunk(0, 0, first), response).ok() &&
                  storage.write_count == writes_before_retry,
              "duplicate chunk after restart is verified against staged bytes and ACKed without rewriting");
        check(recovered.handle(make_chunk(1, 4, second), response).ok(),
              "missing chunk can resume after recovery");
        check(recovered.handle(FinalizeTransfer{transfer_id, file_id}, response).ok() &&
                  recovered.state(transfer_id) == TransferState::Finalized,
              "resumed transfer finalizes after recovered receipts and missing chunk");
    }

    const std::string lost_ack_transfer = "123e4567-e89b-12d3-a456-426614174062";
    const std::string lost_ack_file = "123e4567-e89b-12d3-a456-426614174063";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{lost_ack_transfer, lost_ack_file, 4, 4, 1, std::nullopt}, response).ok(),
              "lost-ACK test begins a transfer");
        storage.fail_checkpoint_after_write = true;
        check(store.handle(ChunkData{lost_ack_transfer, lost_ack_file, 0, 0, 4,
                  [&] { std::string digest; (void)relay::storage::sha256_bytes(first, digest); return digest; }(), first}, response).code ==
                  relay::common::ErrorCode::StorageError,
              "injected lost response after checkpoint commit does not falsely ACK the chunk");
    }
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        check(recovered.recover().ok() && recovered.state(lost_ack_transfer) == TransferState::ReadyToFinalize,
              "restart restores a chunk whose durable checkpoint committed before the lost ACK");
        check(recovered.handle(ChunkData{lost_ack_transfer, lost_ack_file, 0, 0, 4,
                  [&] { std::string digest; (void)relay::storage::sha256_bytes(first, digest); return digest; }(), first}, response).ok(),
              "retry after lost ACK receives idempotent duplicate ACK");
    }

    const std::string uncommitted_transfer = "123e4567-e89b-12d3-a456-426614174068";
    const std::string uncommitted_file = "123e4567-e89b-12d3-a456-426614174069";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{uncommitted_transfer, uncommitted_file, 4, 4, 1, std::nullopt}, response).ok(),
              "pre-checkpoint failure test begins a transfer");
        storage.fail_checkpoint_before_write = true;
        const auto digest = [&] { std::string value; (void)relay::storage::sha256_bytes(first, value); return value; }();
        check(store.handle(ChunkData{uncommitted_transfer, uncommitted_file, 0, 0, 4, digest, first}, response).code ==
                  relay::common::ErrorCode::StorageError,
              "data synced but failed checkpoint write is not acknowledged");
    }
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        check(recovered.recover().ok() && recovered.state(uncommitted_transfer) == TransferState::Created,
              "restart does not accept bytes that lack a committed checkpoint receipt");
        const auto digest = [&] { std::string value; (void)relay::storage::sha256_bytes(first, value); return value; }();
        check(recovered.handle(ChunkData{uncommitted_transfer, uncommitted_file, 0, 0, 4, digest, first}, response).ok(),
              "uncheckpointed chunk can be safely overwritten on retry");
    }

    const std::string corrupt_transfer = "123e4567-e89b-12d3-a456-426614174064";
    const std::string corrupt_file = "123e4567-e89b-12d3-a456-426614174065";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{corrupt_transfer, corrupt_file, 4, 4, 1, std::nullopt}, response).ok(),
              "corrupt-checkpoint test begins a transfer");
    }
    std::error_code resize_error;
    std::filesystem::resize_file(temporary.path() / "checkpoints" /
        (corrupt_transfer + "_" + corrupt_file + ".ckpt"), 8, resize_error);
    check(!resize_error, "checkpoint truncation is applied for recovery test");
    if (!resize_error) {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        check(!recovered.recover().ok(), "truncated checkpoint is rejected during startup recovery");
    }
    std::error_code ignored_remove_error;
    std::filesystem::remove(temporary.path() / "checkpoints" /
        (corrupt_transfer + "_" + corrupt_file + ".ckpt"), ignored_remove_error);
    std::filesystem::remove(temporary.path() / "staging" / corrupt_transfer /
        (corrupt_file + ".part"), ignored_remove_error);

    const std::string missing_stage_transfer = "123e4567-e89b-12d3-a456-426614174066";
    const std::string missing_stage_file = "123e4567-e89b-12d3-a456-426614174067";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{missing_stage_transfer, missing_stage_file, 4, 4, 1, std::nullopt}, response).ok(),
              "missing-stage recovery test begins a transfer");
    }
    std::error_code remove_error;
    std::filesystem::remove(temporary.path() / "staging" / missing_stage_transfer /
        (missing_stage_file + ".part"), remove_error);
    check(!remove_error, "staging file is removed for recovery test");
    if (!remove_error) {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        check(recovered.recover().ok() && !recovered.state(missing_stage_transfer),
              "empty CREATED checkpoint without a staging file is safely discarded after interrupted BEGIN");
    }

    const std::string partial_created_transfer = "123e4567-e89b-12d3-a456-426614174074";
    const std::string partial_created_file = "123e4567-e89b-12d3-a456-426614174075";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{partial_created_transfer, partial_created_file, 8, 4, 2, std::nullopt}, response).ok(),
              "partial CREATED recovery test begins a transfer");
    }
    std::error_code partial_size_error;
    std::filesystem::resize_file(temporary.path() / "staging" / partial_created_transfer /
        (partial_created_file + ".part"), 2, partial_size_error);
    check(!partial_size_error, "staging file is shortened to simulate interrupted initialization");
    if (!partial_size_error) {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        std::error_code repaired_size_error;
        check(recovered.recover().ok() && recovered.state(partial_created_transfer) == TransferState::Created &&
                  std::filesystem::file_size(storage.staging_path(partial_created_transfer, partial_created_file), repaired_size_error) == 8 &&
                  !repaired_size_error,
              "recovery repairs size only for CREATED sessions with no accepted receipts");
    }

    const std::string tampered_transfer = "123e4567-e89b-12d3-a456-426614174070";
    const std::string tampered_file = "123e4567-e89b-12d3-a456-426614174071";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{tampered_transfer, tampered_file, 4, 4, 1, std::nullopt}, response).ok(),
              "receipt-integrity recovery test begins a transfer");
        const auto digest = [&] { std::string value; (void)relay::storage::sha256_bytes(first, value); return value; }();
        check(store.handle(ChunkData{tampered_transfer, tampered_file, 0, 0, 4, digest, first}, response).ok(),
              "receipt-integrity recovery test commits a chunk");
    }
    {
        std::fstream staged(temporary.path() / "staging" / tampered_transfer /
            (tampered_file + ".part"), std::ios::in | std::ios::out | std::ios::binary);
        staged.seekp(0);
        staged.put('X');
        staged.flush();
        check(staged.good(), "staged receipt bytes are changed for recovery integrity test");
    }
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        check(recovered.recover().ok() && !recovered.state(tampered_transfer) &&
                  !std::filesystem::exists(storage.staging_path(tampered_transfer, tampered_file)),
              "recovery rejects and removes staging data whose accepted receipt hash no longer matches");
    }

    const std::string cleanup_transfer = "123e4567-e89b-12d3-a456-426614174072";
    const std::string cleanup_file = "123e4567-e89b-12d3-a456-426614174073";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{cleanup_transfer, cleanup_file, 4, 4, 1, std::nullopt}, response).ok(),
              "interrupted cleanup test begins a transfer");
        storage.fail_checkpoint_remove = true;
        check(store.handle(AbortTransfer{cleanup_transfer, cleanup_file}, response).code ==
                  relay::common::ErrorCode::StorageError &&
                  !std::filesystem::exists(storage.staging_path(cleanup_transfer, cleanup_file)),
              "simulated crash window leaves FAILED checkpoint after staging deletion");
    }
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore recovered{config, &storage};
        check(recovered.recover().ok() &&
                  !std::filesystem::exists(storage.checkpoint_path(cleanup_transfer, cleanup_file)),
              "recovery finishes checkpoint deletion after interrupted failed-session cleanup");
    }
}

void test_expired_checkpoint_failure() {
    using namespace relay::transfer;
    const auto wait_for_expiry_failure = [](TransferSessionStore& store) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{2};
        do {
            const auto result = store.cleanup_inactive();
            if (result.code == relay::common::ErrorCode::StorageError) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    };

    TempDirectory temporary;
    auto config = relay::engine::EngineConfig{};
    config.storage_root = temporary.path().string();
    config.max_file_bytes = 10;
    config.max_total_staging_bytes = 10;
    config.max_transfer_sessions = 3;
    config.max_staged_files = 8;
    config.session_inactivity_timeout_ms = 100;
    ApplicationMessage response;
    const std::string expired_id = "123e4567-e89b-12d3-a456-426614174080";
    const std::string expired_file = "123e4567-e89b-12d3-a456-426614174081";
    const std::string unrelated_id = "123e4567-e89b-12d3-a456-426614174082";
    const std::string unrelated_file = "123e4567-e89b-12d3-a456-426614174083";
    const std::string over_quota_id = "123e4567-e89b-12d3-a456-426614174084";
    {
        CountingStorage storage{temporary.path()};
        TransferSessionStore store{config, &storage};
        check(store.handle(BeginTransfer{expired_id, expired_file, 4, 4, 1, std::nullopt}, response).ok(),
              "expiry checkpoint failure test begins the expiring session");
        storage.fail_checkpoint_before_write = true;
        storage.fail_checkpoint_transfer_id = expired_id;
        check(wait_for_expiry_failure(store),
              "expired-session FAILED checkpoint persistence failure is injected within a bounded wait");
        check(store.state(expired_id) == TransferState::Created,
              "failed expiry persistence leaves the durable active state and reservation intact");

        std::vector<std::byte> checkpoint_before;
        check(storage.read_checkpoint(expired_id, expired_file,
                  maximum_checkpoint_size(config.max_chunks_per_transfer), checkpoint_before).ok(),
              "active checkpoint is readable before blocked requests");
        auto payload = bytes_from("data");
        std::string digest;
        check(relay::storage::sha256_bytes(payload, digest).ok(), "expired-session test chunk digest is calculated");
        const auto writes_before = storage.write_count;
        check(store.handle(ChunkData{expired_id, expired_file, 0, 0, 4, digest, payload}, response).code ==
                  relay::common::ErrorCode::StorageError && storage.write_count == writes_before,
              "expired session rejects CHUNK_DATA without writing or acknowledging bytes");
        check(store.handle(BeginTransfer{expired_id, expired_file, 4, 4, 1, std::nullopt}, response).code ==
                  relay::common::ErrorCode::StorageError,
              "duplicate BEGIN cannot refresh an expired quarantined session");
        check(store.handle(FinalizeTransfer{expired_id, expired_file}, response).code ==
                  relay::common::ErrorCode::StorageError,
              "FINALIZE cannot revive an expired quarantined session");
        std::vector<std::byte> checkpoint_after;
        check(storage.read_checkpoint(expired_id, expired_file,
                  maximum_checkpoint_size(config.max_chunks_per_transfer), checkpoint_after).ok() &&
                  checkpoint_after == checkpoint_before,
              "rejected requests leave the expired session checkpoint timestamp and receipts unchanged");

        check(store.handle(BeginTransfer{unrelated_id, unrelated_file, 6, 6, 1, std::nullopt}, response).ok(),
              "unrelated transfer can begin while the expired session is quarantined");
        check(store.handle(BeginTransfer{over_quota_id, expired_file, 1, 1, 1, std::nullopt}, response).code ==
                  relay::common::ErrorCode::ResourceExhausted,
              "expired staging bytes remain charged while FAILED persistence is unavailable");

        storage.fail_checkpoint_before_write = false;
        storage.fail_checkpoint_transfer_id.clear();
        check(store.cleanup_inactive().ok() && !store.state(expired_id).has_value() &&
                  !std::filesystem::exists(storage.staging_path(expired_id, expired_file)) &&
                  !std::filesystem::exists(storage.checkpoint_path(expired_id, expired_file)),
              "cleanup retry persists FAILED, deletes staging and checkpoint, then releases the expired session");
        check(store.handle(BeginTransfer{over_quota_id, expired_file, 4, 4, 1, std::nullopt}, response).ok(),
              "aggregate staging quota is reusable only after successful cleanup");
    }

    TempDirectory capacity_temporary;
    auto capacity_config = config;
    capacity_config.storage_root = capacity_temporary.path().string();
    capacity_config.max_transfer_sessions = 1;
    const std::string capacity_expired_id = "123e4567-e89b-12d3-a456-426614174089";
    const std::string capacity_expired_file = "123e4567-e89b-12d3-a456-426614174090";
    const std::string capacity_unrelated_id = "123e4567-e89b-12d3-a456-426614174091";
    {
        CountingStorage storage{capacity_temporary.path()};
        TransferSessionStore store{capacity_config, &storage};
        check(store.handle(BeginTransfer{capacity_expired_id, capacity_expired_file, 4, 4, 1, std::nullopt}, response).ok(),
              "active-capacity test begins its expiring session");
        storage.fail_checkpoint_before_write = true;
        storage.fail_checkpoint_transfer_id = capacity_expired_id;
        check(wait_for_expiry_failure(store),
              "active-capacity test expires while FAILED persistence is unavailable");
        check(store.handle(BeginTransfer{capacity_unrelated_id, unrelated_file, 1, 1, 1, std::nullopt}, response).code ==
                  relay::common::ErrorCode::ResourceExhausted,
              "expired session retains its active slot until FAILED state is durable");
        storage.fail_checkpoint_before_write = false;
        storage.fail_checkpoint_transfer_id.clear();
        check(store.cleanup_inactive().ok() && !store.state(capacity_expired_id),
              "active slot is released after cleanup succeeds");
        check(store.handle(BeginTransfer{capacity_unrelated_id, unrelated_file, 1, 1, 1, std::nullopt}, response).ok(),
              "unrelated transfer can use the released active slot");
    }

    TempDirectory restart_temporary;
    auto restart_config = config;
    restart_config.storage_root = restart_temporary.path().string();
    restart_config.session_inactivity_timeout_ms = 100;
    const std::string restart_id = "123e4567-e89b-12d3-a456-426614174085";
    const std::string restart_file = "123e4567-e89b-12d3-a456-426614174086";
    {
        CountingStorage storage{restart_temporary.path()};
        TransferSessionStore store{restart_config, &storage};
        check(store.handle(BeginTransfer{restart_id, restart_file, 4, 4, 1, std::nullopt}, response).ok(),
              "restart expiry test begins an active transfer");
        storage.fail_checkpoint_before_write = true;
        storage.fail_checkpoint_transfer_id = restart_id;
        check(wait_for_expiry_failure(store),
              "restart expiry test injects FAILED checkpoint persistence failure");
    }
    {
        CountingStorage storage{restart_temporary.path()};
        auto recovered_config = restart_config;
        recovered_config.session_inactivity_timeout_ms = 1;
        TransferSessionStore recovered{recovered_config, &storage};
        check(recovered.recover().ok() && !recovered.state(restart_id) &&
                  !std::filesystem::exists(storage.staging_path(restart_id, restart_file)) &&
                  !std::filesystem::exists(storage.checkpoint_path(restart_id, restart_file)),
              "restart recovery expires and removes the old checkpoint instead of restoring it as usable");
    }
}

void test_posix_storage_permissions() {
#ifndef _WIN32
    using namespace std::filesystem;
    const std::string transfer = "123e4567-e89b-12d3-a456-426614174087";
    const std::string file = "123e4567-e89b-12d3-a456-426614174088";

    TempDirectory insecure_root;
    create_directories(insecure_root.path());
    permissions(insecure_root.path(), perms::owner_all | perms::group_read | perms::group_exec,
                perm_options::replace);
    {
        relay::storage::LocalStorage storage{insecure_root.path()};
        const auto result = storage.create_staging_file(transfer, file, 1);
        check(result.code == relay::common::ErrorCode::StorageError,
              "POSIX storage rejects a pre-existing root with group permissions");
    }
    check((status(insecure_root.path()).permissions() & (perms::group_all | perms::others_all)) != perms::none,
          "POSIX storage does not chmod an unexpected root to hide unsafe permissions");

    TempDirectory insecure_checkpoint_directory;
    create_directories(insecure_checkpoint_directory.path());
    permissions(insecure_checkpoint_directory.path(), perms::owner_all, perm_options::replace);
    create_directory(insecure_checkpoint_directory.path() / "staging");
    create_directory(insecure_checkpoint_directory.path() / "checkpoints");
    permissions(insecure_checkpoint_directory.path() / "staging", perms::owner_all, perm_options::replace);
    permissions(insecure_checkpoint_directory.path() / "checkpoints",
                perms::owner_all | perms::group_read | perms::group_exec, perm_options::replace);
    {
        relay::storage::LocalStorage storage{insecure_checkpoint_directory.path()};
        check(storage.create_staging_file(transfer, file, 1).code == relay::common::ErrorCode::StorageError,
              "POSIX storage rejects a pre-existing non-private checkpoint directory");
    }

    TempDirectory insecure_files;
    const std::array<std::byte, 1> checkpoint_bytes{std::byte{0x42}};
    std::filesystem::path staging_path;
    std::filesystem::path checkpoint_path;
    {
        relay::storage::LocalStorage storage{insecure_files.path()};
        check(storage.create_staging_file(transfer, file, 1).ok(),
              "POSIX permission test creates a private staging file");
        check(storage.write_checkpoint(transfer, file, checkpoint_bytes).ok(),
              "POSIX permission test creates a private checkpoint");
        staging_path = storage.staging_path(transfer, file);
        checkpoint_path = storage.checkpoint_path(transfer, file);
    }
    permissions(staging_path, perms::owner_read | perms::owner_write | perms::group_read,
                perm_options::replace);
    permissions(checkpoint_path, perms::owner_read | perms::owner_write | perms::group_read,
                perm_options::replace);
    {
        relay::storage::LocalStorage storage{insecure_files.path()};
        check(!storage.open_staging_file(transfer, file, 1).ok(),
              "POSIX recovery rejects a group-readable staging file");
        std::vector<std::byte> readback;
        check(!storage.read_checkpoint(transfer, file, 1024, readback).ok(),
              "POSIX recovery rejects a group-readable checkpoint");
    }
    permissions(staging_path, perms::owner_read | perms::owner_write, perm_options::replace);
    permissions(staging_path.parent_path(),
                perms::owner_all | perms::group_read | perms::group_exec, perm_options::replace);
    {
        relay::storage::LocalStorage storage{insecure_files.path()};
        check(!storage.open_staging_file(transfer, file, 1).ok(),
              "POSIX recovery rejects a group-traversable transfer directory");
    }
#endif
}

void test_session_lifecycle() {
    using namespace relay::transfer;
    TempDirectory temporary;
    auto config = relay::engine::EngineConfig{};
    config.storage_root = temporary.path().string();
    config.max_transfer_sessions = 1;
    config.max_staged_files = 8;
    config.max_file_bytes = 8;
    config.max_total_staging_bytes = 8;
    config.session_inactivity_timeout_ms = 60000;
    CountingStorage storage{temporary.path()};
    TransferSessionStore store{config, &storage};
    ApplicationMessage response;
    const std::string abort_id = "123e4567-e89b-12d3-a456-426614174040";
    const std::string abort_file = "123e4567-e89b-12d3-a456-426614174041";
    auto failed_create_config = config;
    failed_create_config.storage_root = (temporary.path() / "failed-create").string();
    failed_create_config.max_total_staging_bytes = 4;
    CountingStorage failed_create_storage{failed_create_config.storage_root};
    failed_create_storage.fail_create = true;
    TransferSessionStore failed_create_store{failed_create_config, &failed_create_storage};
    const std::string failed_create_id = "123e4567-e89b-12d3-a456-426614174057";
    const std::string failed_create_file = "123e4567-e89b-12d3-a456-426614174058";
    const auto failed_create = failed_create_store.handle(
        BeginTransfer{failed_create_id, failed_create_file, 4, 4, 1, std::nullopt}, response);
    check(failed_create.code == relay::common::ErrorCode::StorageError &&
              !failed_create_store.state(failed_create_id).has_value(),
          "failed storage initialization leaves no session or quota reservation");
    failed_create_storage.fail_create = false;
    const auto retry_create = failed_create_store.handle(
        BeginTransfer{failed_create_id, failed_create_file, 4, 4, 1, std::nullopt}, response);
    check(retry_create.ok() || retry_create.code == relay::common::ErrorCode::StorageError,
          "storage initialization retry is not rejected by a stale quota reservation");
    report_error("storage initialization retry failed", retry_create);
    if (retry_create.code == relay::common::ErrorCode::ResourceExhausted) return;
    if (!retry_create.ok()) return;
    check(failed_create_store.handle(AbortTransfer{failed_create_id, failed_create_file}, response).ok(),
          "storage initialization retry is cleaned up");

    const auto initial_begin = store.handle(BeginTransfer{abort_id, abort_file, 4, 4, 1, std::nullopt}, response);
    check(initial_begin.ok(), "abort lifecycle session begins");
    report_error("abort lifecycle BEGIN failed", initial_begin);
    if (!initial_begin.ok()) return;
    storage.fail_remove = true;
    check(store.handle(AbortTransfer{abort_id, abort_file}, response).code == relay::common::ErrorCode::StorageError &&
              store.state(abort_id) == TransferState::Failed,
          "failed abort reports storage failure and retains a failed session");
    check(store.cleanup_inactive().code == relay::common::ErrorCode::StorageError &&
              store.state(abort_id) == TransferState::Failed,
          "repeated injected deletion failure remains visible and retains failed state and its byte charge");
    const std::string next_id = "123e4567-e89b-12d3-a456-426614174042";
    const std::string next_file = "123e4567-e89b-12d3-a456-426614174043";
    const auto next_begin = store.handle(BeginTransfer{next_id, next_file, 4, 4, 1, std::nullopt}, response);
    check(next_begin.ok(),
          "failed session releases active capacity but retains its staging-byte reservation");
    report_error("second lifecycle BEGIN failed", next_begin);
    if (!next_begin.ok()) return;
    check(store.handle(AbortTransfer{next_id, next_file}, response).code == relay::common::ErrorCode::StorageError &&
              store.state(next_id) == TransferState::Failed,
          "second abort failure releases active capacity while retaining its staging file");
    const std::string over_quota_id = "123e4567-e89b-12d3-a456-426614174044";
    const auto retained_quota_error = store.handle(
        BeginTransfer{over_quota_id, abort_file, 1, 1, 1, std::nullopt}, response);
    check(retained_quota_error.code == relay::common::ErrorCode::ResourceExhausted &&
              retained_quota_error.message.find("aggregate staging") != std::string::npos,
          "failed removal continues to count against staging byte quota after active capacity is free");
    storage.fail_remove = false;
    check(store.cleanup_inactive().ok() && !store.state(abort_id).has_value() && !store.state(next_id).has_value(),
          "cleanup retries failed removals and drops state only after deletion");
    check(!std::filesystem::exists(storage.staging_path(abort_id, abort_file)) &&
              !std::filesystem::exists(storage.staging_path(next_id, next_file)),
          "successful failed-session cleanup removes both staging files");
    const std::string success_abort_id = "123e4567-e89b-12d3-a456-426614174055";
    const std::string success_abort_file = "123e4567-e89b-12d3-a456-426614174056";
    check(store.handle(BeginTransfer{success_abort_id, success_abort_file, 4, 4, 1, std::nullopt}, response).ok() &&
              store.handle(AbortTransfer{success_abort_id, success_abort_file}, response).ok() &&
              std::get<AbortTransferAck>(response).removed,
          "explicit abort removes staging data successfully");
    const std::string quota_reuse_id = "123e4567-e89b-12d3-a456-426614174045";
    check(store.handle(BeginTransfer{quota_reuse_id, abort_file, 8, 8, 1, std::nullopt}, response).ok(),
          "removed staging file releases aggregate quota");
    check(store.handle(AbortTransfer{quota_reuse_id, abort_file}, response).ok(),
          "quota reuse session releases its active slot for later lifecycle tests");

    TempDirectory expiry_directory;
    auto expiry_config = config;
    expiry_config.storage_root = expiry_directory.path().string();
    expiry_config.session_inactivity_timeout_ms = 20;
    CountingStorage expiry_storage{expiry_directory.path()};
    TransferSessionStore expiry_store{expiry_config, &expiry_storage};
    const std::string expiring_id = "123e4567-e89b-12d3-a456-426614174053";
    const std::string expiring_file = "123e4567-e89b-12d3-a456-426614174054";
    const auto expiry_begin = expiry_store.handle(BeginTransfer{expiring_id, expiring_file, 4, 4, 1, std::nullopt}, response);
    check(expiry_begin.ok(),
          "expiry test session begins");
    report_error("expiry lifecycle BEGIN failed", expiry_begin);
    if (!expiry_begin.ok()) return;
    std::this_thread::sleep_for(std::chrono::milliseconds{30});
    check(expiry_store.cleanup_inactive().ok() && !expiry_store.state(expiring_id).has_value(),
          "inactive receiving session expires and is removed");
    check(!std::filesystem::exists(expiry_storage.staging_path(expiring_id, expiring_file)),
          "expired session cleanup removes its staging file");

    const std::string concurrent_id = "123e4567-e89b-12d3-a456-426614174048";
    const std::string concurrent_file = "123e4567-e89b-12d3-a456-426614174049";
    const auto concurrent_begin = store.handle(BeginTransfer{concurrent_id, concurrent_file, 1, 1, 1, std::nullopt}, response);
    check(concurrent_begin.ok(),
          "concurrent cleanup test session begins");
    report_error("concurrent lifecycle BEGIN failed", concurrent_begin);
    if (!concurrent_begin.ok()) return;
    auto concurrent_bytes = bytes_from("C");
    std::string concurrent_hash;
    check(relay::storage::sha256_bytes(concurrent_bytes, concurrent_hash).ok(), "concurrent chunk digest is calculated");
    storage.block_write = true;
    ApplicationMessage concurrent_response;
    relay::common::EngineError concurrent_write_error;
    std::thread chunk_thread([&] {
        concurrent_write_error = store.handle(
            ChunkData{concurrent_id, concurrent_file, 0, 0, 1, concurrent_hash, concurrent_bytes}, concurrent_response);
    });
    bool write_entered = false;
    {
        std::unique_lock lock{storage.block_mutex};
        write_entered = storage.block_cv.wait_for(
            lock, std::chrono::seconds{2}, [&] { return storage.write_entered; });
        if (!write_entered) storage.release_write = true;
    }
    storage.block_cv.notify_all();
    if (!write_entered) {
        chunk_thread.join();
        storage.block_write = false;
        check(false, "chunk writer reaches the injected blocking storage write");
        return;
    }
    relay::common::EngineError concurrent_cleanup_error;
    std::thread cleanup_thread([&] { concurrent_cleanup_error = store.cleanup_inactive(); });
    std::this_thread::sleep_for(std::chrono::milliseconds{5});
    {
        std::lock_guard lock{storage.block_mutex};
        storage.release_write = true;
    }
    storage.block_cv.notify_all();
    chunk_thread.join();
    cleanup_thread.join();
    storage.block_write = false;
    check(concurrent_write_error.ok() && concurrent_cleanup_error.ok() &&
              store.state(concurrent_id) == TransferState::ReadyToFinalize,
          "cleanup waits for an active chunk write and observes its refreshed inactivity deadline");
    check(store.handle(AbortTransfer{concurrent_id, concurrent_file}, response).ok(),
          "concurrent write test session aborts after cleanup serialization check");

    const std::string finalized_id = "123e4567-e89b-12d3-a456-426614174046";
    const std::string finalized_file = "123e4567-e89b-12d3-a456-426614174047";
    const auto finalized_begin = store.handle(BeginTransfer{finalized_id, finalized_file, 1, 1, 1, std::nullopt}, response);
    check(finalized_begin.ok(),
          "finalized lifecycle session begins");
    report_error("finalized lifecycle BEGIN failed", finalized_begin);
    if (!finalized_begin.ok()) return;
    auto final_data = bytes_from("F");
    std::string final_hash;
    check(relay::storage::sha256_bytes(final_data, final_hash).ok(), "finalized lifecycle digest is calculated");
    check(store.handle(ChunkData{finalized_id, finalized_file, 0, 0, 1, final_hash, final_data}, response).ok() &&
              store.handle(FinalizeTransfer{finalized_id, finalized_file}, response).ok(),
          "lifecycle transfer finalizes");
    std::this_thread::sleep_for(std::chrono::milliseconds{35});
    check(store.cleanup_inactive().ok() && store.state(finalized_id) == TransferState::Finalized &&
              std::filesystem::exists(storage.staging_path(finalized_id, finalized_file)),
          "expiry cleanup preserves finalized staging files");
    check(!store.handle(AbortTransfer{finalized_id, finalized_file}, response).ok(),
          "finalized staging files cannot be removed by abort");
    const std::string post_finalize_id = "123e4567-e89b-12d3-a456-426614174050";
    const std::string post_finalize_file = "123e4567-e89b-12d3-a456-426614174051";
    check(store.handle(BeginTransfer{post_finalize_id, post_finalize_file, 7, 7, 1, std::nullopt}, response).ok(),
          "finalization releases active-session capacity but retains staged-byte accounting");
    const std::string post_finalize_over_id = "123e4567-e89b-12d3-a456-426614174052";
    check(store.handle(BeginTransfer{post_finalize_over_id, abort_file, 1, 1, 1, std::nullopt}, response).code ==
              relay::common::ErrorCode::ResourceExhausted,
          "finalized staging file remains charged to aggregate storage quota");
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
    app_error = exchange_application(TransferStatusRequest{app_transfer_id}, app_response);
    check(app_error.ok() && std::holds_alternative<TransferError>(app_response) &&
              std::get<TransferError>(app_response).error_code == relay::common::ErrorCode::ProtocolError,
          "legacy unauthenticated TCP sessions cannot invoke transfer status");
    relay::transport::Frame malformed_status_request;
    malformed_status_request.request_id = 880;
    malformed_status_request.operation = relay::transport::Operation::TransferStatusRequest;
    malformed_status_request.payload = {std::byte{0}, std::byte{36}, std::byte{'x'}};
    std::vector<std::byte> malformed_status_bytes;
    check(relay::transport::encode_frame(malformed_status_request, config.max_payload_bytes, malformed_status_bytes).ok() &&
              application_socket.send_all(malformed_status_bytes, std::chrono::seconds{1}).ok(),
          "malformed status request reaches the TCP request handler");
    relay::transport::Frame malformed_status_response;
    relay::transfer::ApplicationMessage malformed_status_message;
    const auto malformed_status_receive = receive_test_frame(
        application_socket, config.max_payload_bytes, std::chrono::seconds{1}, malformed_status_response);
    check(malformed_status_receive.ok() && malformed_status_response.request_id == malformed_status_request.request_id &&
              malformed_status_response.operation == relay::transport::Operation::TransferError &&
              relay::transfer::decode_application_message(malformed_status_response.operation,
                  malformed_status_response.payload, config, malformed_status_message).ok() &&
              std::holds_alternative<relay::transfer::TransferError>(malformed_status_message),
          "malformed status request receives a bounded error and leaves the server process alive");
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
    const std::string abort_transfer_id = "123e4567-e89b-12d3-a456-426614174060";
    const std::string abort_file_id = "123e4567-e89b-12d3-a456-426614174061";
    app_error = exchange_application(BeginTransfer{abort_transfer_id, abort_file_id, 1, 1, 1, std::nullopt}, app_response);
    check(app_error.ok() && std::holds_alternative<BeginTransferAck>(app_response),
          "ABORT integration session begins");
    app_error = exchange_application(AbortTransfer{abort_transfer_id, abort_file_id}, app_response);
    check(app_error.ok() && std::holds_alternative<AbortTransferAck>(app_response) &&
              std::get<AbortTransferAck>(app_response).removed,
          "ABORT_TRANSFER removes staging data over TCP");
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
    bool unsupported_limit = true;
    for (std::uint32_t attempt = 1; attempt < config.max_invalid_requests_per_connection; ++attempt) {
        unsupported.request_id = 31 + attempt;
        check(relay::transport::encode_frame(unsupported, config.max_payload_bytes, unsupported_bytes).ok() &&
                  raw_socket.send_all(unsupported_bytes, std::chrono::seconds{1}).ok() &&
                  receive_test_frame(raw_socket, config.max_payload_bytes, std::chrono::seconds{1}, response).ok() &&
                  response.operation == relay::transport::Operation::Error,
              "unsupported request remains rejected within its connection budget");
    }
    std::array<std::byte, 1> unsupported_closed{};
    unsupported_limit = raw_socket.receive_exact(unsupported_closed, std::chrono::seconds{1}).code ==
                        relay::common::ErrorCode::Disconnected;
    check(unsupported_limit, "unsupported opcode requests close at the configured invalid-request limit");
    raw_socket.close();

    relay::transport::TcpSocket invalid_ping_socket;
    check(invalid_ping_socket.connect("127.0.0.1", server.bound_port(), std::chrono::seconds{1}).ok(),
          "client connects for invalid PING limit test");
    relay::transport::Frame invalid_ping;
    invalid_ping.operation = relay::transport::Operation::Ping;
    invalid_ping.payload = {std::byte{1}};
    std::vector<std::byte> invalid_ping_bytes;
    bool invalid_ping_responses = true;
    for (std::uint32_t attempt = 0; attempt < 7; ++attempt) {
        invalid_ping.request_id = 100 + attempt;
        invalid_ping_responses = invalid_ping_responses &&
            relay::transport::encode_frame(invalid_ping, config.max_payload_bytes, invalid_ping_bytes).ok() &&
            invalid_ping_socket.send_all(invalid_ping_bytes, std::chrono::seconds{1}).ok() &&
            receive_test_frame(invalid_ping_socket, config.max_payload_bytes, std::chrono::seconds{1}, response).ok() &&
            response.operation == relay::transport::Operation::Error;
    }
    relay::transport::Frame valid_ping;
    valid_ping.operation = relay::transport::Operation::Ping;
    valid_ping.request_id = 107;
    check(relay::transport::encode_frame(valid_ping, config.max_payload_bytes, invalid_ping_bytes).ok() &&
              invalid_ping_socket.send_all(invalid_ping_bytes, std::chrono::seconds{1}).ok() &&
              receive_test_frame(invalid_ping_socket, config.max_payload_bytes, std::chrono::seconds{1}, response).ok() &&
              response.operation == relay::transport::Operation::Pong,
          "valid request resets the consecutive invalid-request counter");
    for (std::uint32_t attempt = 0; attempt < 8; ++attempt) {
        invalid_ping.request_id = 200 + attempt;
        const bool sent = relay::transport::encode_frame(invalid_ping, config.max_payload_bytes, invalid_ping_bytes).ok() &&
            invalid_ping_socket.send_all(invalid_ping_bytes, std::chrono::seconds{1}).ok();
        if (!sent) { invalid_ping_responses = false; break; }
        const auto received = receive_test_frame(invalid_ping_socket, config.max_payload_bytes, std::chrono::seconds{1}, response);
        invalid_ping_responses = invalid_ping_responses && received.ok() && response.operation == relay::transport::Operation::Error;
    }
    std::array<std::byte, 1> invalid_ping_closed{};
    invalid_ping_responses = invalid_ping_responses &&
        invalid_ping_socket.receive_exact(invalid_ping_closed, std::chrono::seconds{1}).code == relay::common::ErrorCode::Disconnected;
    check(invalid_ping_responses, "invalid PING payloads are counted and close after the threshold");
    invalid_ping_socket.close();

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
    std::array<std::byte, 1> after_malformed_frame{};
    check(malformed_socket.receive_exact(after_malformed_frame, std::chrono::seconds{1}).code ==
              relay::common::ErrorCode::Disconnected,
          "malformed transport frames close the client connection immediately");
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
    TempDirectory stop_server_storage;
    stop_config.storage_root = stop_server_storage.path().string();
    relay::transport::TcpServer stop_server{stop_config};
    const auto stop_server_start = stop_server.start();
    check(stop_server_start.ok(), "separate server starts for stop-during-I/O test");
    if (!stop_server_start.ok()) {
        report_error("stop-during-I/O server startup", stop_server_start);
        return;
    }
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
    test_storage_root_lock();
    test_authenticated_service();
    test_checkpoint_recovery();
    test_expired_checkpoint_failure();
    test_posix_storage_permissions();
    test_session_lifecycle();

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
