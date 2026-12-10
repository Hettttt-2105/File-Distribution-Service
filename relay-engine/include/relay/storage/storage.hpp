#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

#include "relay/common/error.hpp"

namespace relay::storage {

using TransferId = std::string;
using FileId = std::string;

// Storage contract shared by the in-memory protocol tests and local staging backend.
class IStorage {
public:
    virtual ~IStorage() = default;

    [[nodiscard]] virtual common::EngineError create_staging_file(
        const TransferId& transfer_id,
        const FileId& file_id,
        std::uint64_t expected_size) = 0;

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
