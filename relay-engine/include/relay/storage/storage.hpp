#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "relay/common/error.hpp"

namespace relay::storage {

using TransferId = std::string;
using FileId = std::string;

struct CheckpointRef { TransferId transfer_id; FileId file_id; };

// Storage contract shared by the in-memory protocol tests and local staging backend.
class IStorage {
public:
    virtual ~IStorage() = default;

    [[nodiscard]] virtual common::EngineError create_staging_file(
        const TransferId& transfer_id,
        const FileId& file_id,
        std::uint64_t expected_size) = 0;

    [[nodiscard]] virtual common::EngineError open_staging_file(
        const TransferId& transfer_id, const FileId& file_id, std::uint64_t expected_size,
        bool allow_empty_created_resize = false) = 0;

    [[nodiscard]] virtual common::EngineError write_checkpoint(
        const TransferId& transfer_id, const FileId& file_id, std::span<const std::byte> bytes) = 0;

    [[nodiscard]] virtual common::EngineError list_checkpoints(
        std::size_t max_count, std::vector<CheckpointRef>& checkpoints) = 0;

    [[nodiscard]] virtual common::EngineError list_staging_files(
        std::size_t max_count, std::vector<CheckpointRef>& files) = 0;

    [[nodiscard]] virtual common::EngineError read_checkpoint(
        const TransferId& transfer_id, const FileId& file_id, std::size_t max_bytes,
        std::vector<std::byte>& bytes) = 0;

    [[nodiscard]] virtual common::EngineError remove_checkpoint(
        const TransferId& transfer_id, const FileId& file_id) = 0;

    [[nodiscard]] virtual common::EngineError write_at(
        const TransferId& transfer_id,
        const FileId& file_id,
        std::uint64_t offset,
        std::span<const std::byte> data) = 0;

    [[nodiscard]] virtual common::EngineError sync_file(
        const TransferId& transfer_id,
        const FileId& file_id) = 0;

    [[nodiscard]] virtual common::EngineError read_at(
        const TransferId& transfer_id,
        const FileId& file_id,
        std::uint64_t offset,
        std::span<std::byte> data) = 0;

    // A successful return means the staging pathname has been removed. Failure
    // leaves ownership with the caller, which must retain its accounting.
    [[nodiscard]] virtual common::EngineError remove_staging_file(
        const TransferId& transfer_id,
        const FileId& file_id) = 0;

    [[nodiscard]] virtual common::EngineError sha256_file(
        const TransferId& transfer_id,
        const FileId& file_id,
        std::string& digest) = 0;
};

} // namespace relay::storage
