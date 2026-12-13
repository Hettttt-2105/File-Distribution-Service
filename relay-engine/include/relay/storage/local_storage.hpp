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

    [[nodiscard]] common::EngineError acquire_exclusive_root_lock();

    [[nodiscard]] common::EngineError create_staging_file(
        const TransferId& transfer_id, const FileId& file_id, std::uint64_t expected_size) override;
    [[nodiscard]] common::EngineError open_staging_file(
        const TransferId& transfer_id, const FileId& file_id, std::uint64_t expected_size,
        bool allow_empty_created_resize = false) override;
    [[nodiscard]] common::EngineError write_checkpoint(
        const TransferId& transfer_id, const FileId& file_id, std::span<const std::byte> bytes) override;
    [[nodiscard]] common::EngineError list_checkpoints(
        std::size_t max_count, std::vector<CheckpointRef>& checkpoints) override;
    [[nodiscard]] common::EngineError list_staging_files(
        std::size_t max_count, std::vector<CheckpointRef>& files) override;
    [[nodiscard]] common::EngineError read_checkpoint(
        const TransferId& transfer_id, const FileId& file_id, std::size_t max_bytes,
        std::vector<std::byte>& bytes) override;
    [[nodiscard]] common::EngineError remove_checkpoint(
        const TransferId& transfer_id, const FileId& file_id) override;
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
    [[nodiscard]] std::filesystem::path checkpoint_path(
        const TransferId& transfer_id, const FileId& file_id) const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

[[nodiscard]] common::EngineError sha256_bytes(std::span<const std::byte> data, std::string& digest);

} // namespace relay::storage
