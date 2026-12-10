#pragma once

#include "relay/transfer/protocol.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace relay::transfer {

struct CheckpointChunk {
    std::uint64_t index{};
    std::uint64_t offset{};
    std::uint32_t length{};
    std::string sha256;
};

struct TransferCheckpoint {
    BeginTransfer metadata;
    TransferState state{TransferState::Created};
    std::optional<std::string> finalized_sha256;
    std::uint64_t created_unix_ms{};
    std::uint64_t last_activity_unix_ms{};
    std::vector<CheckpointChunk> chunks;
};

[[nodiscard]] common::EngineError encode_checkpoint(
    const TransferCheckpoint& checkpoint, const engine::EngineConfig& config,
    std::vector<std::byte>& encoded);
[[nodiscard]] common::EngineError decode_checkpoint(
    std::span<const std::byte> encoded, const engine::EngineConfig& config,
    TransferCheckpoint& checkpoint);
[[nodiscard]] std::size_t maximum_checkpoint_size(std::uint64_t max_chunks) noexcept;

} // namespace relay::transfer
