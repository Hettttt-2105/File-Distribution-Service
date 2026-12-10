#pragma once

#include "relay/storage/storage.hpp"

#include <filesystem>
#include <memory>
#include <span>

namespace relay::storage {

class LocalStorage final : public IStorage {
public:
    explicit LocalStorage(std::filesystem::path root);
    ~LocalStorage() override;
    LocalStorage(const LocalStorage&) = delete;
    LocalStorage& operator=(const LocalStorage&) = delete;

    [[nodiscard]] common::EngineError create_staging_file(
        const TransferId& transfer_id, const FileId& file_id, std::uint64_t expected_size) override;
    [[nodiscard]] common::EngineError write_at(
        const TransferId& transfer_id, const FileId& file_id, std::uint64_t offset,
        std::span<const std::byte> data) override;
    [[nodiscard]] common::EngineError sync_file(
        const TransferId& transfer_id, const FileId& file_id) override;
    [[nodiscard]] common::EngineError read_at(
        const TransferId& transfer_id, const FileId& file_id, std::uint64_t offset,
        std::span<std::byte> data) override;
    [[nodiscard]] common::EngineError remove_staging_file(
        const TransferId& transfer_id, const FileId& file_id) override;
    [[nodiscard]] common::EngineError sha256_file(
        const TransferId& transfer_id, const FileId& file_id, std::string& digest) override;

    [[nodiscard]] std::filesystem::path staging_path(
        const TransferId& transfer_id, const FileId& file_id) const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

[[nodiscard]] common::EngineError sha256_bytes(std::span<const std::byte> data, std::string& digest);

} // namespace relay::storage
