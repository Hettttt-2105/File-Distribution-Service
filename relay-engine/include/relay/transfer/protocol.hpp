#pragma once

#include "relay/common/error.hpp"
#include "relay/engine/config.hpp"
#include "relay/transport/frame.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace relay::transfer {

enum class TransferState : std::uint8_t {
    Created = 1,
    Receiving = 2,
    ReadyToFinalize = 3,
    Finalized = 4,
    Failed = 5,
    Releasing = 6,
};

struct BeginTransfer { std::string transfer_id, file_id; std::uint64_t file_size{}; std::uint32_t chunk_size{}; std::uint64_t total_chunks{}; std::optional<std::string> expected_sha256; };
struct BeginTransferAck { std::string transfer_id, file_id; std::uint32_t chunk_size{}; std::uint64_t total_chunks{}; TransferState status{TransferState::Created}; };
struct ChunkData { std::string transfer_id, file_id; std::uint64_t chunk_index{}, offset{}; std::uint32_t payload_length{}; std::string expected_sha256; std::vector<std::byte> payload; };
struct ChunkAck { std::string transfer_id, file_id; std::uint64_t chunk_index{}; bool accepted{}; common::ErrorCode error_code{common::ErrorCode::None}; };
struct FinalizeTransfer { std::string transfer_id, file_id; };
struct FinalizeTransferAck { std::string transfer_id, file_id; bool finalized{}; std::uint64_t missing_chunk_count{}; };
struct AbortTransfer { std::string transfer_id, file_id; };
struct AbortTransferAck { std::string transfer_id, file_id; bool removed{}; };
struct TransferStatusRequest { std::string transfer_id; };
// State 0 is reserved for NOT_FOUND and is never persisted in a session checkpoint.
struct TransferStatusResponse {
    std::string transfer_id;
    std::uint8_t state{};
    std::uint64_t expected_file_size{};
    std::uint32_t chunk_size{};
    std::uint64_t total_chunks{};
    std::uint64_t accepted_chunks{};
    std::uint64_t last_activity_unix_ms{};
};
struct TransferError { common::ErrorCode error_code{common::ErrorCode::ProtocolError}; std::string message; };

using ApplicationMessage = std::variant<BeginTransfer, BeginTransferAck, ChunkData, ChunkAck,
                                        FinalizeTransfer, FinalizeTransferAck, AbortTransfer, AbortTransferAck,
                                        TransferStatusRequest, TransferStatusResponse, TransferError>;

[[nodiscard]] transport::Operation opcode_for(const ApplicationMessage& message) noexcept;
[[nodiscard]] common::EngineError encode_application_message(
    const ApplicationMessage& message, const engine::EngineConfig& config, std::vector<std::byte>& payload);
[[nodiscard]] common::EngineError decode_application_message(
    transport::Operation opcode, std::span<const std::byte> payload,
    const engine::EngineConfig& config, ApplicationMessage& message);
[[nodiscard]] bool valid_identifier(std::string_view value) noexcept;
[[nodiscard]] bool valid_sha256(std::string_view value) noexcept;

} // namespace relay::transfer
