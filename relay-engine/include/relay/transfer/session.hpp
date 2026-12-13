#pragma once

#include "relay/transfer/protocol.hpp"
#include "relay/transfer/checkpoint.hpp"
#include "relay/storage/storage.hpp"

#include <cstdint>
#include <chrono>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace relay::transfer {

struct ChunkReceipt { std::uint64_t offset{}; std::uint32_t length{}; std::string expected_sha256; };

struct TransferSession {
    std::string transfer_id, file_id;
    std::uint64_t file_size{}, total_chunks{};
    std::uint32_t chunk_size{};
    std::optional<std::string> expected_sha256;
    std::optional<std::string> finalized_sha256;
    TransferState state{TransferState::Created};
    std::unordered_map<std::uint64_t, ChunkReceipt> accepted_chunks;
    std::chrono::steady_clock::time_point last_activity{std::chrono::steady_clock::now()};
    std::chrono::system_clock::time_point created_at{std::chrono::system_clock::now()};
    std::chrono::system_clock::time_point last_activity_at{created_at};
    // In-memory quarantine while persisting expiry to the durable checkpoint fails.
    bool expiry_checkpoint_pending{false};
};

struct TransferStatus {
    std::uint8_t state{};
    std::uint64_t file_size{};
    std::uint32_t chunk_size{};
    std::uint64_t total_chunks{};
    std::uint64_t accepted_chunks{};
    std::uint64_t last_activity_unix_ms{};
};

struct ExportMetadata {
    std::string transfer_id, file_id, sha256;
    std::uint64_t file_size{};
};

class TransferSessionStore {
public:
    explicit TransferSessionStore(engine::EngineConfig config = {}, storage::IStorage* storage = nullptr);
    [[nodiscard]] common::EngineError handle(const ApplicationMessage& request, ApplicationMessage& response);
    [[nodiscard]] common::EngineError cleanup_inactive();
    [[nodiscard]] common::EngineError recover();
    [[nodiscard]] std::optional<TransferState> state(std::string_view transfer_id) const;
    [[nodiscard]] std::optional<TransferStatus> status(std::string_view transfer_id) const;
    [[nodiscard]] common::EngineError begin_export(std::string_view transfer_id, std::string_view file_id, ExportMetadata& metadata);
    [[nodiscard]] common::EngineError read_export_chunk(std::string_view transfer_id, std::string_view file_id,
        std::uint64_t offset, std::span<std::byte> bytes);
    void end_export(std::string_view transfer_id, std::string_view file_id) noexcept;
    [[nodiscard]] common::EngineError release_finalized(std::string_view transfer_id, std::string_view file_id, bool& removed);
private:
    [[nodiscard]] common::EngineError cleanup_inactive_locked(std::chrono::steady_clock::time_point now);
    [[nodiscard]] common::EngineError persist_locked(const TransferSession& session);
    [[nodiscard]] common::EngineError cleanup_failed_locked(
        std::unordered_map<std::string, TransferSession>::iterator it);
    engine::EngineConfig config_;
    storage::IStorage* storage_{};
    mutable std::mutex mutex_;
    std::uint64_t total_expected_bytes_{0};
    bool recovered_{false};
    bool recovery_attempted_{false};
    common::EngineError recovery_result_{};
    std::unordered_map<std::string, TransferSession> sessions_;
    std::unordered_map<std::string, std::size_t> export_leases_;
};

} // namespace relay::transfer
