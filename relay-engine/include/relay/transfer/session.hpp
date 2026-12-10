#pragma once

#include "relay/transfer/protocol.hpp"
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
    TransferState state{TransferState::Created};
    std::unordered_map<std::uint64_t, ChunkReceipt> accepted_chunks;
    std::chrono::steady_clock::time_point last_activity{std::chrono::steady_clock::now()};
};

class TransferSessionStore {
public:
    explicit TransferSessionStore(engine::EngineConfig config = {}, storage::IStorage* storage = nullptr);
    [[nodiscard]] common::EngineError handle(const ApplicationMessage& request, ApplicationMessage& response);
    [[nodiscard]] common::EngineError cleanup_inactive();
    [[nodiscard]] std::optional<TransferState> state(std::string_view transfer_id) const;
private:
    [[nodiscard]] common::EngineError cleanup_inactive_locked(std::chrono::steady_clock::time_point now);
    engine::EngineConfig config_;
    storage::IStorage* storage_{};
    mutable std::mutex mutex_;
    std::uint64_t total_expected_bytes_{0};
    std::unordered_map<std::string, TransferSession> sessions_;
};

} // namespace relay::transfer
