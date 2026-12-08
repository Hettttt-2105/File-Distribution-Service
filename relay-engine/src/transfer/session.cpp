#include "relay/transfer/session.hpp"
#include "relay/storage/local_storage.hpp"

#include <algorithm>
#include <new>
#include <limits>
#include <utility>

namespace relay::transfer {
namespace {
common::EngineError error(common::ErrorCode code, std::string message) { return {code, std::move(message)}; }
bool same_digest(std::string_view left, std::string_view right) {
    if (left.size() != right.size()) return false;
    for (std::size_t i = 0; i < left.size(); ++i) {
        const auto lower = [](char c) { return c >= 'A' && c <= 'F' ? static_cast<char>(c - 'A' + 'a') : c; };
        if (lower(left[i]) != lower(right[i])) return false;
    }
    return true;
}
}

TransferSessionStore::TransferSessionStore(engine::EngineConfig config, storage::IStorage* storage)
    : config_(std::move(config)), storage_(storage) {}

common::EngineError TransferSessionStore::handle(const ApplicationMessage& request, ApplicationMessage& response) {
    std::lock_guard lock{mutex_};
    response = TransferError{};
    if (const auto* begin = std::get_if<BeginTransfer>(&request)) {
        std::vector<std::byte> validation;
        auto valid = encode_application_message(request, config_, validation);
        if (!valid.ok()) return valid;
        const auto found = sessions_.find(begin->transfer_id);
        if (found != sessions_.end()) {
            const auto& old = found->second;
            if (old.file_id != begin->file_id || old.file_size != begin->file_size || old.chunk_size != begin->chunk_size ||
                old.total_chunks != begin->total_chunks || old.expected_sha256 != begin->expected_sha256) {
                return error(common::ErrorCode::Conflict, "transfer ID already exists with different metadata");
            }
            response = BeginTransferAck{old.transfer_id, old.file_id, old.chunk_size, old.total_chunks, old.state};
            return {};
        }
        if (sessions_.size() >= config_.max_transfer_sessions) return error(common::ErrorCode::ResourceExhausted, "maximum in-memory transfer sessions reached");
        if (total_expected_bytes_ > config_.max_total_staging_bytes ||
            begin->file_size > config_.max_total_staging_bytes - total_expected_bytes_)
            return error(common::ErrorCode::ResourceExhausted, "maximum aggregate staging size reached");
        if (storage_ != nullptr) {
            const auto create_error = storage_->create_staging_file(begin->transfer_id, begin->file_id, begin->file_size);
            if (!create_error.ok()) return create_error;
        }
        TransferSession session{begin->transfer_id, begin->file_id, begin->file_size, begin->total_chunks, begin->chunk_size,
                                begin->expected_sha256, TransferState::Created, {}};
        response = BeginTransferAck{session.transfer_id, session.file_id, session.chunk_size, session.total_chunks, session.state};
        try {
            sessions_.emplace(session.transfer_id, std::move(session));
        } catch (const std::bad_alloc&) {
            return error(common::ErrorCode::ResourceExhausted, "unable to allocate in-memory transfer session");
        }
        total_expected_bytes_ += begin->file_size;
        return {};
    }

    if (const auto* chunk = std::get_if<ChunkData>(&request)) {
        auto found = sessions_.find(chunk->transfer_id);
        if (found == sessions_.end()) return error(common::ErrorCode::InvalidState, "transfer session does not exist");
        auto& session = found->second;
        auto reject = [&](common::ErrorCode code, std::string message) {
            response = ChunkAck{chunk->transfer_id, chunk->file_id, chunk->chunk_index, false, code};
            return error(code, std::move(message));
        };
        if (!valid_identifier(chunk->transfer_id) || !valid_identifier(chunk->file_id) || chunk->file_id != session.file_id ||
            !valid_sha256(chunk->expected_sha256) || chunk->payload_length != chunk->payload.size() || chunk->payload.empty() ||
            chunk->payload_length > config_.max_chunk_bytes || config_.max_payload_bytes < 163 ||
            chunk->payload_length > config_.max_payload_bytes - 162) return reject(common::ErrorCode::InvalidArgument, "invalid chunk request metadata");
        if (session.state == TransferState::Finalized || session.state == TransferState::Failed) return reject(common::ErrorCode::InvalidState, "transfer is not accepting chunks");
        if (chunk->chunk_index >= session.total_chunks) return reject(common::ErrorCode::InvalidArgument, "chunk index is out of range");
        if (chunk->chunk_index > (session.file_size - 1) / session.chunk_size) return reject(common::ErrorCode::InvalidArgument, "chunk index overflows expected offset");
        const std::uint64_t expected_offset = chunk->chunk_index * static_cast<std::uint64_t>(session.chunk_size);
        const std::uint64_t expected_length = std::min<std::uint64_t>(session.chunk_size, session.file_size - expected_offset);
        if (chunk->offset != expected_offset || chunk->payload_length != expected_length ||
            chunk->offset > session.file_size || chunk->payload_length > session.file_size - chunk->offset)
            return reject(common::ErrorCode::InvalidArgument, "chunk offset or length does not match transfer geometry");

        std::string actual_chunk_hash;
        const auto hash_error = storage::sha256_bytes(chunk->payload, actual_chunk_hash);
        if (!hash_error.ok()) return reject(hash_error.code, hash_error.message);
        if (!same_digest(actual_chunk_hash, chunk->expected_sha256))
            return reject(common::ErrorCode::IntegrityError, "chunk SHA-256 does not match expected hash");

        const auto previous = session.accepted_chunks.find(chunk->chunk_index);
        if (previous != session.accepted_chunks.end()) {
            if (previous->second.offset == chunk->offset && previous->second.length == chunk->payload_length &&
                previous->second.expected_sha256 == chunk->expected_sha256) {
                response = ChunkAck{chunk->transfer_id, chunk->file_id, chunk->chunk_index, true, common::ErrorCode::None};
                return {};
            }
            session.state = TransferState::Failed;
            return reject(common::ErrorCode::Conflict, "chunk retry conflicts with previously accepted metadata");
        }
        if (session.accepted_chunks.size() >= config_.max_chunks_per_transfer)
            return reject(common::ErrorCode::ResourceExhausted, "accepted chunk limit reached");
        if (storage_ != nullptr) {
            const auto write_error = storage_->write_at(chunk->transfer_id, chunk->file_id, chunk->offset, chunk->payload);
            if (!write_error.ok()) return reject(write_error.code, write_error.message);
            const auto sync_error = storage_->sync_file(chunk->transfer_id, chunk->file_id);
            if (!sync_error.ok()) return reject(sync_error.code, sync_error.message);
        }
        try {
            session.accepted_chunks.emplace(chunk->chunk_index, ChunkReceipt{chunk->offset, chunk->payload_length, chunk->expected_sha256});
        } catch (const std::bad_alloc&) {
            return reject(common::ErrorCode::ResourceExhausted, "unable to allocate chunk receipt");
        }
        session.state = session.accepted_chunks.size() == session.total_chunks ? TransferState::ReadyToFinalize : TransferState::Receiving;
        response = ChunkAck{chunk->transfer_id, chunk->file_id, chunk->chunk_index, true, common::ErrorCode::None};
        return {};
    }

    if (const auto* finalize = std::get_if<FinalizeTransfer>(&request)) {
        const auto found = sessions_.find(finalize->transfer_id);
        if (found == sessions_.end()) return error(common::ErrorCode::InvalidState, "transfer session does not exist");
        auto& session = found->second;
        if (finalize->file_id != session.file_id) return error(common::ErrorCode::InvalidArgument, "file ID does not match transfer");
        if (session.state == TransferState::Failed) return error(common::ErrorCode::InvalidState, "failed transfer cannot be finalized");
        if (session.state == TransferState::Finalized) {
            response = FinalizeTransferAck{session.transfer_id, session.file_id, true, 0};
            return {};
        }
        if (session.accepted_chunks.size() != session.total_chunks) {
            response = FinalizeTransferAck{session.transfer_id, session.file_id, false, session.total_chunks - session.accepted_chunks.size()};
            return error(common::ErrorCode::Conflict, "transfer has missing chunks");
        }
        if (session.state != TransferState::ReadyToFinalize) return error(common::ErrorCode::InvalidState, "invalid transfer state for finalization");
        if (storage_ != nullptr) {
            std::string actual_file_hash;
            const auto hash_error = storage_->sha256_file(finalize->transfer_id, finalize->file_id, actual_file_hash);
            if (!hash_error.ok()) return hash_error;
            if (session.expected_sha256 && !same_digest(actual_file_hash, *session.expected_sha256)) {
                session.state = TransferState::Failed;
                return error(common::ErrorCode::IntegrityError, "whole-file SHA-256 does not match expected hash");
            }
        }
        session.state = TransferState::Finalized;
        response = FinalizeTransferAck{session.transfer_id, session.file_id, true, 0};
        return {};
    }
    return error(common::ErrorCode::ProtocolError, "message is not a transfer request");
}

std::optional<TransferState> TransferSessionStore::state(std::string_view transfer_id) const {
    std::lock_guard lock{mutex_};
    const auto found = sessions_.find(std::string{transfer_id});
    if (found == sessions_.end()) return std::nullopt;
    return found->second.state;
}

} // namespace relay::transfer
