#include "relay/transfer/session.hpp"

#include "relay/storage/local_storage.hpp"

#include <algorithm>
#include <cctype>
#include <new>
#include <unordered_set>
#include <utility>

namespace relay::transfer {
namespace {

common::EngineError error(const common::ErrorCode code, std::string message) {
    return {code, std::move(message)};
}

std::string normalized_digest(std::string value) {
    for (auto& c : value) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return value;
}

bool same_digest(const std::string_view left, const std::string_view right) {
    if (left.size() != right.size()) return false;
    for (std::size_t i = 0; i < left.size(); ++i) {
        const auto lower = [](const char c) { return c >= 'A' && c <= 'F' ? static_cast<char>(c - 'A' + 'a') : c; };
        if (lower(left[i]) != lower(right[i])) return false;
    }
    return true;
}

bool is_active(const TransferState state) {
    return state == TransferState::Created || state == TransferState::Receiving ||
           state == TransferState::ReadyToFinalize;
}

std::uint64_t unix_milliseconds(const std::chrono::system_clock::time_point time) {
    const auto value = std::chrono::duration_cast<std::chrono::milliseconds>(time.time_since_epoch()).count();
    return value <= 0 ? 1U : static_cast<std::uint64_t>(value);
}

std::chrono::system_clock::time_point from_unix_milliseconds(const std::uint64_t value) {
    return std::chrono::system_clock::time_point{std::chrono::milliseconds{value}};
}

bool is_within_clock_skew(const std::uint64_t value, const std::uint64_t now) {
    constexpr std::uint64_t kAllowedFutureSkewMs = 5U * 60U * 1000U;
    return value <= now || value - now <= kAllowedFutureSkewMs;
}

TransferCheckpoint to_checkpoint(const TransferSession& session) {
    TransferCheckpoint checkpoint;
    checkpoint.metadata = BeginTransfer{session.transfer_id, session.file_id, session.file_size,
        session.chunk_size, session.total_chunks, session.expected_sha256};
    checkpoint.state = session.state;
    checkpoint.finalized_sha256 = session.finalized_sha256;
    checkpoint.created_unix_ms = unix_milliseconds(session.created_at);
    checkpoint.last_activity_unix_ms = std::max(checkpoint.created_unix_ms,
        unix_milliseconds(session.last_activity_at));
    if (session.state == TransferState::Created || session.state == TransferState::Receiving ||
        session.state == TransferState::ReadyToFinalize) {
        checkpoint.chunks.reserve(session.accepted_chunks.size());
        for (const auto& [index, receipt] : session.accepted_chunks)
            checkpoint.chunks.push_back({index, receipt.offset, receipt.length, receipt.expected_sha256});
        std::sort(checkpoint.chunks.begin(), checkpoint.chunks.end(),
            [](const auto& left, const auto& right) { return left.index < right.index; });
    }
    return checkpoint;
}

} // namespace

TransferSessionStore::TransferSessionStore(engine::EngineConfig config, storage::IStorage* storage)
    : config_(std::move(config)), storage_(storage) {}

common::EngineError TransferSessionStore::persist_locked(const TransferSession& session) {
    if (storage_ == nullptr) return {};
    try {
        const auto checkpoint = to_checkpoint(session);
        std::vector<std::byte> encoded;
        const auto encode_error = encode_checkpoint(checkpoint, config_, encoded);
        if (!encode_error.ok()) return encode_error;
        return storage_->write_checkpoint(session.transfer_id, session.file_id, encoded);
    } catch (const std::bad_alloc&) {
        return error(common::ErrorCode::ResourceExhausted, "unable to allocate bounded transfer checkpoint");
    }
}

common::EngineError TransferSessionStore::cleanup_failed_locked(
    const std::unordered_map<std::string, TransferSession>::iterator it) {
    auto& session = it->second;
    session.state = TransferState::Failed;
    session.accepted_chunks.clear();
    auto checkpoint_error = persist_locked(session);
    if (!checkpoint_error.ok()) return checkpoint_error;
    if (storage_ != nullptr) {
        const auto remove_error = storage_->remove_staging_file(session.transfer_id, session.file_id);
        if (!remove_error.ok()) return remove_error;
        const auto checkpoint_remove_error = storage_->remove_checkpoint(session.transfer_id, session.file_id);
        if (!checkpoint_remove_error.ok()) return checkpoint_remove_error;
    }
    total_expected_bytes_ -= session.file_size;
    sessions_.erase(it);
    return {};
}

common::EngineError TransferSessionStore::cleanup_inactive_locked(
    const std::chrono::steady_clock::time_point now) {
    common::EngineError first_error;
    const auto timeout = std::chrono::milliseconds{config_.session_inactivity_timeout_ms};
    for (auto it = sessions_.begin(); it != sessions_.end();) {
        auto& session = it->second;
        if (is_active(session.state) &&
            (session.expiry_checkpoint_pending || now - session.last_activity >= timeout)) {
            // Block this session immediately. If the checkpoint write fails, the
            // persisted state remains recoverable but requests in this process
            // must not revive the session before cleanup can retry.
            session.expiry_checkpoint_pending = true;
            TransferSession failed;
            try { failed = session; }
            catch (const std::bad_alloc&) {
                if (first_error.ok()) first_error = error(common::ErrorCode::ResourceExhausted,
                    "unable to allocate failed-session checkpoint");
                ++it;
                continue;
            }
            failed.state = TransferState::Failed;
            failed.expiry_checkpoint_pending = false;
            failed.accepted_chunks.clear();
            failed.last_activity = now;
            failed.last_activity_at = std::chrono::system_clock::now();
            const auto write_error = persist_locked(failed);
            if (!write_error.ok()) {
                if (first_error.ok()) first_error = write_error;
                ++it;
                continue;
            }
            session = std::move(failed);
        }
        if (session.state != TransferState::Failed) { ++it; continue; }
        const auto current = it++;
        const auto cleanup_error = cleanup_failed_locked(current);
        if (!cleanup_error.ok() && first_error.ok()) first_error = cleanup_error;
    }
    return first_error;
}

common::EngineError TransferSessionStore::cleanup_inactive() {
    std::lock_guard lock{mutex_};
    return cleanup_inactive_locked(std::chrono::steady_clock::now());
}

common::EngineError TransferSessionStore::recover() {
    std::lock_guard lock{mutex_};
    if (recovery_attempted_) return recovery_result_;
    recovery_attempted_ = true;
    if (storage_ == nullptr) { recovered_ = true; return {}; }
    const auto fail = [this](common::EngineError failure) {
        recovery_result_ = std::move(failure);
        return recovery_result_;
    };

    std::vector<storage::CheckpointRef> refs;
    auto result = storage_->list_checkpoints(config_.max_staged_files, refs);
    if (!result.ok()) return fail(result);
    std::vector<storage::CheckpointRef> staged_files;
    result = storage_->list_staging_files(config_.max_staged_files, staged_files);
    if (!result.ok()) return fail(result);
    const auto storage_key = [](const storage::CheckpointRef& ref) {
        return ref.transfer_id + "_" + ref.file_id;
    };
    std::unordered_set<std::string> checkpoint_keys;
    std::unordered_set<std::string> staged_keys;
    try {
        checkpoint_keys.reserve(refs.size());
        for (const auto& ref : refs) checkpoint_keys.insert(storage_key(ref));
        staged_keys.reserve(staged_files.size());
        for (const auto& staged : staged_files) {
            if (!checkpoint_keys.contains(storage_key(staged)))
                return fail(error(common::ErrorCode::StorageError,
                    "staging contains a file without a durable checkpoint"));
            staged_keys.insert(storage_key(staged));
        }
    } catch (const std::bad_alloc&) {
        return fail(error(common::ErrorCode::ResourceExhausted, "unable to validate recovered storage inventory"));
    }
    const auto maximum = maximum_checkpoint_size(config_.max_chunks_per_transfer);
    const auto wall_now = std::chrono::system_clock::now();
    const auto now_ms = unix_milliseconds(wall_now);
    const auto steady_now = std::chrono::steady_clock::now();

    for (const auto& ref : refs) {
        std::vector<std::byte> encoded;
        result = storage_->read_checkpoint(ref.transfer_id, ref.file_id, maximum, encoded);
        if (!result.ok()) return fail(result);
        TransferCheckpoint checkpoint;
        result = decode_checkpoint(encoded, config_, checkpoint);
        if (!result.ok()) return fail(result);
        if (checkpoint.metadata.transfer_id != ref.transfer_id || checkpoint.metadata.file_id != ref.file_id)
            return fail(error(common::ErrorCode::StorageError, "checkpoint identifiers do not match their derived storage name"));
        if (!is_within_clock_skew(checkpoint.created_unix_ms, now_ms) ||
            !is_within_clock_skew(checkpoint.last_activity_unix_ms, now_ms))
            return fail(error(common::ErrorCode::StorageError, "checkpoint timestamp is outside the allowed clock range"));
        if (sessions_.contains(ref.transfer_id))
            return fail(error(common::ErrorCode::Conflict, "multiple checkpoints claim the same transfer ID"));
        if (!staged_keys.contains(storage_key(ref))) {
            if (checkpoint.state == TransferState::Releasing) {
                result = storage_->remove_checkpoint(ref.transfer_id, ref.file_id);
                if (!result.ok()) return fail(result);
                continue;
            }
            if (checkpoint.state != TransferState::Failed &&
                !(checkpoint.state == TransferState::Created && checkpoint.chunks.empty()))
                return fail(error(common::ErrorCode::StorageError,
                    "checkpoint has no corresponding staging file"));
            result = storage_->remove_checkpoint(ref.transfer_id, ref.file_id);
            if (!result.ok()) return fail(result);
            continue;
        }

        if (checkpoint.state == TransferState::Failed) {
            result = storage_->remove_staging_file(ref.transfer_id, ref.file_id);
            if (!result.ok()) return fail(result);
            result = storage_->remove_checkpoint(ref.transfer_id, ref.file_id);
            if (!result.ok()) return fail(result);
            continue;
        }

        if (sessions_.size() >= config_.max_staged_files ||
            total_expected_bytes_ > config_.max_total_staging_bytes ||
            checkpoint.metadata.file_size > config_.max_total_staging_bytes - total_expected_bytes_)
            return fail(error(common::ErrorCode::ResourceExhausted, "recovered staging state exceeds configured limits"));
        const bool checkpoint_active = is_active(checkpoint.state);
        if (checkpoint_active && static_cast<std::size_t>(std::count_if(sessions_.begin(), sessions_.end(),
                [](const auto& item) { return is_active(item.second.state); })) >= config_.max_transfer_sessions)
            return fail(error(common::ErrorCode::ResourceExhausted, "recovered active sessions exceed configured limit"));

        result = storage_->open_staging_file(ref.transfer_id, ref.file_id, checkpoint.metadata.file_size,
            checkpoint.state == TransferState::Created && checkpoint.chunks.empty());
        if (!result.ok()) return fail(result);
        bool receipts_valid = true;
        for (const auto& receipt : checkpoint.chunks) {
            std::vector<std::byte> range;
            try { range.resize(receipt.length); }
            catch (const std::bad_alloc&) { return fail(error(common::ErrorCode::ResourceExhausted, "unable to allocate recovered chunk verification buffer")); }
            result = storage_->read_at(ref.transfer_id, ref.file_id, receipt.offset, range);
            if (!result.ok()) return fail(result);
            std::string actual_hash;
            result = storage::sha256_bytes(range, actual_hash);
            if (!result.ok()) return fail(result);
            if (!same_digest(actual_hash, receipt.sha256)) { receipts_valid = false; break; }
        }
        if (receipts_valid && checkpoint.state == TransferState::ReadyToFinalize && checkpoint.metadata.expected_sha256) {
            std::string whole_hash;
            result = storage_->sha256_file(ref.transfer_id, ref.file_id, whole_hash);
            if (!result.ok()) return fail(result);
            receipts_valid = same_digest(whole_hash, *checkpoint.metadata.expected_sha256);
        }
        if (receipts_valid && (checkpoint.state == TransferState::Finalized || checkpoint.state == TransferState::Releasing)) {
            std::string whole_hash;
            result = storage_->sha256_file(ref.transfer_id, ref.file_id, whole_hash);
            if (!result.ok()) return fail(result);
            receipts_valid = checkpoint.finalized_sha256 && same_digest(whole_hash, *checkpoint.finalized_sha256);
        }
        if (!receipts_valid) {
            checkpoint.state = TransferState::Failed;
            checkpoint.finalized_sha256.reset();
            checkpoint.chunks.clear();
            checkpoint.last_activity_unix_ms = now_ms;
            std::vector<std::byte> failed_bytes;
            result = encode_checkpoint(checkpoint, config_, failed_bytes);
            if (!result.ok()) return fail(result);
            result = storage_->write_checkpoint(ref.transfer_id, ref.file_id, failed_bytes);
            if (!result.ok()) return fail(result);
        }

        TransferSession session;
        session.transfer_id = checkpoint.metadata.transfer_id;
        session.file_id = checkpoint.metadata.file_id;
        session.file_size = checkpoint.metadata.file_size;
        session.chunk_size = checkpoint.metadata.chunk_size;
        session.total_chunks = checkpoint.metadata.total_chunks;
        session.expected_sha256 = checkpoint.metadata.expected_sha256;
        session.finalized_sha256 = checkpoint.finalized_sha256;
        session.state = receipts_valid ? checkpoint.state : TransferState::Failed;
        session.created_at = from_unix_milliseconds(checkpoint.created_unix_ms);
        session.last_activity_at = from_unix_milliseconds(checkpoint.last_activity_unix_ms);
        auto age = wall_now - session.last_activity_at;
        if (age < std::chrono::system_clock::duration::zero()) age = std::chrono::system_clock::duration::zero();
        session.last_activity = steady_now - std::chrono::duration_cast<std::chrono::steady_clock::duration>(age);
        if (session.state == TransferState::Created || session.state == TransferState::Receiving ||
            session.state == TransferState::ReadyToFinalize) {
            try {
                for (const auto& receipt : checkpoint.chunks)
                    session.accepted_chunks.emplace(receipt.index,
                        ChunkReceipt{receipt.offset, receipt.length, normalized_digest(receipt.sha256)});
            } catch (const std::bad_alloc&) {
                return fail(error(common::ErrorCode::ResourceExhausted, "unable to restore bounded chunk receipts"));
            }
        }
        try {
            sessions_.emplace(session.transfer_id, std::move(session));
        } catch (const std::bad_alloc&) {
            return fail(error(common::ErrorCode::ResourceExhausted, "unable to restore transfer session"));
        }
        total_expected_bytes_ += checkpoint.metadata.file_size;
        if (!receipts_valid || checkpoint.state == TransferState::Failed) {
            const auto inserted = sessions_.find(ref.transfer_id);
            const auto cleanup_error = cleanup_failed_locked(inserted);
            if (!cleanup_error.ok()) {
                // Retain failed state and its charge; periodic cleanup retries safely.
            }
        }
    }
    recovered_ = true;
    recovery_result_ = cleanup_inactive_locked(steady_now);
    if (!recovery_result_.ok()) return recovery_result_;
    return {};
}

common::EngineError TransferSessionStore::handle(
    const ApplicationMessage& request, ApplicationMessage& response) {
    std::lock_guard lock{mutex_};
    response = TransferError{};
    const auto cleanup_error = cleanup_inactive_locked(std::chrono::steady_clock::now());
    if (!cleanup_error.ok()) {
        std::string_view request_transfer_id;
        if (const auto* begin = std::get_if<BeginTransfer>(&request)) request_transfer_id = begin->transfer_id;
        else if (const auto* chunk = std::get_if<ChunkData>(&request)) request_transfer_id = chunk->transfer_id;
        else if (const auto* finalize = std::get_if<FinalizeTransfer>(&request)) request_transfer_id = finalize->transfer_id;
        else if (const auto* abort = std::get_if<AbortTransfer>(&request)) request_transfer_id = abort->transfer_id;

        // A failed cleanup keeps its FAILED record and byte reservation, but an
        // unrelated transfer may proceed while the cleanup worker retries. Keep
        // surfacing the failure when this request targets the retained session.
        if (request_transfer_id.empty()) return cleanup_error;
        const auto pending = sessions_.find(std::string{request_transfer_id});
        if (pending != sessions_.end() &&
            (pending->second.state == TransferState::Failed || pending->second.expiry_checkpoint_pending))
            return cleanup_error;
    }

    if (const auto* begin = std::get_if<BeginTransfer>(&request)) {
        std::vector<std::byte> validation;
        auto valid = encode_application_message(request, config_, validation);
        if (!valid.ok()) return valid;
        const auto found = sessions_.find(begin->transfer_id);
        if (found != sessions_.end()) {
            TransferSession candidate;
            try { candidate = found->second; }
            catch (const std::bad_alloc&) { return error(common::ErrorCode::ResourceExhausted, "unable to refresh transfer checkpoint"); }
            const bool hashes_match = candidate.expected_sha256.has_value() == begin->expected_sha256.has_value() &&
                (!candidate.expected_sha256 || same_digest(*candidate.expected_sha256, *begin->expected_sha256));
            if (candidate.file_id != begin->file_id || candidate.file_size != begin->file_size ||
                candidate.chunk_size != begin->chunk_size || candidate.total_chunks != begin->total_chunks || !hashes_match)
                return error(common::ErrorCode::Conflict, "transfer ID already exists with different metadata");
            candidate.last_activity = std::chrono::steady_clock::now();
            candidate.last_activity_at = std::chrono::system_clock::now();
            const auto persist_error = persist_locked(candidate);
            if (!persist_error.ok()) return persist_error;
            found->second = std::move(candidate);
            response = BeginTransferAck{begin->transfer_id, begin->file_id, begin->chunk_size,
                begin->total_chunks, found->second.state};
            return {};
        }
        const auto active_count = static_cast<std::size_t>(std::count_if(
            sessions_.begin(), sessions_.end(), [](const auto& pair) { return is_active(pair.second.state); }));
        if (active_count >= config_.max_transfer_sessions)
            return error(common::ErrorCode::ResourceExhausted, "maximum active transfer sessions reached");
        if (sessions_.size() >= config_.max_staged_files)
            return error(common::ErrorCode::ResourceExhausted, "maximum retained staging file count reached");
        if (total_expected_bytes_ > config_.max_total_staging_bytes ||
            begin->file_size > config_.max_total_staging_bytes - total_expected_bytes_)
            return error(common::ErrorCode::ResourceExhausted, "maximum aggregate staging size reached");

        TransferSession session;
        session.transfer_id = begin->transfer_id;
        session.file_id = begin->file_id;
        session.file_size = begin->file_size;
        session.chunk_size = begin->chunk_size;
        session.total_chunks = begin->total_chunks;
        session.expected_sha256 = begin->expected_sha256 ?
            std::optional<std::string>{normalized_digest(*begin->expected_sha256)} : std::nullopt;
        session.state = TransferState::Created;
        session.last_activity = std::chrono::steady_clock::now();
        session.created_at = std::chrono::system_clock::now();
        session.last_activity_at = session.created_at;
        auto persist_error = persist_locked(session);
        if (!persist_error.ok()) {
            if (storage_ != nullptr) (void)storage_->remove_checkpoint(session.transfer_id, session.file_id);
            return persist_error;
        }
        if (storage_ != nullptr) {
            const auto create_error = storage_->create_staging_file(begin->transfer_id, begin->file_id, begin->file_size);
            if (!create_error.ok()) {
                const auto checkpoint_remove_error = storage_->remove_checkpoint(begin->transfer_id, begin->file_id);
                if (!checkpoint_remove_error.ok()) return checkpoint_remove_error;
                return create_error;
            }
        }
        try {
            const auto [inserted_at, inserted] = sessions_.emplace(session.transfer_id, std::move(session));
            if (!inserted) {
                if (storage_ != nullptr) {
                    (void)storage_->remove_staging_file(begin->transfer_id, begin->file_id);
                    (void)storage_->remove_checkpoint(begin->transfer_id, begin->file_id);
                }
                return error(common::ErrorCode::Conflict, "transfer ID already exists");
            }
            total_expected_bytes_ += begin->file_size;
            response = BeginTransferAck{begin->transfer_id, begin->file_id, begin->chunk_size,
                begin->total_chunks, TransferState::Created};
            (void)inserted_at;
            return {};
        } catch (const std::bad_alloc&) {
            if (storage_ != nullptr) {
                (void)storage_->remove_staging_file(begin->transfer_id, begin->file_id);
                (void)storage_->remove_checkpoint(begin->transfer_id, begin->file_id);
            }
            return error(common::ErrorCode::ResourceExhausted, "unable to allocate in-memory transfer session");
        }
    }

    if (const auto* chunk = std::get_if<ChunkData>(&request)) {
        const auto found = sessions_.find(chunk->transfer_id);
        if (found == sessions_.end()) return error(common::ErrorCode::InvalidState, "transfer session does not exist");
        auto& session = found->second;
        auto reject = [&](const common::ErrorCode code, std::string message) {
            response = ChunkAck{chunk->transfer_id, chunk->file_id, chunk->chunk_index, false, code};
            return error(code, std::move(message));
        };
        if (!valid_identifier(chunk->transfer_id) || !valid_identifier(chunk->file_id) || chunk->file_id != session.file_id ||
            !valid_sha256(chunk->expected_sha256) || chunk->payload_length != chunk->payload.size() || chunk->payload.empty() ||
            chunk->payload_length > config_.max_chunk_bytes || config_.max_payload_bytes < 163 ||
            chunk->payload_length > config_.max_payload_bytes - 162)
            return reject(common::ErrorCode::InvalidArgument, "invalid chunk request metadata");
        if (session.state == TransferState::Finalized || session.state == TransferState::Releasing || session.state == TransferState::Failed)
            return reject(common::ErrorCode::InvalidState, "transfer is not accepting chunks");
        if (chunk->chunk_index >= session.total_chunks ||
            chunk->chunk_index > (session.file_size - 1) / session.chunk_size)
            return reject(common::ErrorCode::InvalidArgument, "chunk index is out of range");
        const std::uint64_t expected_offset = chunk->chunk_index * static_cast<std::uint64_t>(session.chunk_size);
        const std::uint64_t expected_length = std::min<std::uint64_t>(session.chunk_size, session.file_size - expected_offset);
        if (chunk->offset != expected_offset || chunk->payload_length != expected_length ||
            chunk->offset > session.file_size || chunk->payload_length > session.file_size - chunk->offset)
            return reject(common::ErrorCode::InvalidArgument, "chunk offset or length does not match transfer geometry");
        std::string actual_chunk_hash;
        auto hash_error = storage::sha256_bytes(chunk->payload, actual_chunk_hash);
        if (!hash_error.ok()) return reject(hash_error.code, hash_error.message);
        if (!same_digest(actual_chunk_hash, chunk->expected_sha256))
            return reject(common::ErrorCode::IntegrityError, "chunk SHA-256 does not match expected hash");

        const auto previous = session.accepted_chunks.find(chunk->chunk_index);
        if (previous != session.accepted_chunks.end()) {
            if (previous->second.offset != chunk->offset || previous->second.length != chunk->payload_length ||
                !same_digest(previous->second.expected_sha256, chunk->expected_sha256)) {
                TransferSession failed;
                try { failed = session; } catch (const std::bad_alloc&) { return reject(common::ErrorCode::ResourceExhausted, "unable to persist failed transfer state"); }
                failed.state = TransferState::Failed; failed.accepted_chunks.clear();
                failed.last_activity_at = std::chrono::system_clock::now();
                const auto write_error = persist_locked(failed);
                if (!write_error.ok()) return reject(write_error.code, write_error.message);
                session = std::move(failed);
                return reject(common::ErrorCode::Conflict, "chunk retry conflicts with previously accepted metadata");
            }
            if (storage_ != nullptr) {
                std::vector<std::byte> stored;
                try { stored.resize(chunk->payload_length); }
                catch (const std::bad_alloc&) { return reject(common::ErrorCode::ResourceExhausted, "unable to allocate duplicate verification buffer"); }
                const auto read_error = storage_->read_at(chunk->transfer_id, chunk->file_id, chunk->offset, stored);
                if (!read_error.ok()) return reject(read_error.code, read_error.message);
                std::string stored_hash;
                const auto stored_hash_error = storage::sha256_bytes(stored, stored_hash);
                if (!stored_hash_error.ok()) return reject(stored_hash_error.code, stored_hash_error.message);
                if (!same_digest(stored_hash, previous->second.expected_sha256)) {
                    TransferSession failed;
                    try { failed = session; } catch (const std::bad_alloc&) { return reject(common::ErrorCode::ResourceExhausted, "unable to persist failed transfer state"); }
                    failed.state = TransferState::Failed; failed.accepted_chunks.clear();
                    failed.last_activity_at = std::chrono::system_clock::now();
                    const auto write_error = persist_locked(failed);
                    if (!write_error.ok()) return reject(write_error.code, write_error.message);
                    session = std::move(failed);
                    return reject(common::ErrorCode::IntegrityError, "stored chunk bytes no longer match the accepted digest");
                }
            }
            TransferSession candidate;
            try { candidate = session; }
            catch (const std::bad_alloc&) { return reject(common::ErrorCode::ResourceExhausted, "unable to refresh duplicate receipt checkpoint"); }
            candidate.last_activity = std::chrono::steady_clock::now();
            candidate.last_activity_at = std::chrono::system_clock::now();
            const auto write_error = persist_locked(candidate);
            if (!write_error.ok()) return reject(write_error.code, write_error.message);
            session = std::move(candidate);
            response = ChunkAck{chunk->transfer_id, chunk->file_id, chunk->chunk_index, true, common::ErrorCode::None};
            return {};
        }
        if (session.accepted_chunks.size() >= config_.max_chunks_per_transfer)
            return reject(common::ErrorCode::ResourceExhausted, "accepted chunk limit reached");
        if (storage_ != nullptr) {
            const auto write_error = storage_->write_at(chunk->transfer_id, chunk->file_id, chunk->offset, chunk->payload);
            if (!write_error.ok()) return reject(write_error.code, write_error.message);
            const auto sync_error = storage_->sync_file(chunk->transfer_id, chunk->file_id);
            if (!sync_error.ok()) return reject(sync_error.code, sync_error.message);
        }
        TransferSession candidate;
        try {
            candidate = session;
            candidate.accepted_chunks.emplace(chunk->chunk_index,
                ChunkReceipt{chunk->offset, chunk->payload_length, normalized_digest(chunk->expected_sha256)});
        } catch (const std::bad_alloc&) {
            return reject(common::ErrorCode::ResourceExhausted, "unable to allocate chunk receipt");
        }
        candidate.last_activity = std::chrono::steady_clock::now();
        candidate.last_activity_at = std::chrono::system_clock::now();
        candidate.state = candidate.accepted_chunks.size() == candidate.total_chunks ?
            TransferState::ReadyToFinalize : TransferState::Receiving;
        const auto persist_error = persist_locked(candidate);
        if (!persist_error.ok()) return reject(persist_error.code, persist_error.message);
        session = std::move(candidate);
        response = ChunkAck{chunk->transfer_id, chunk->file_id, chunk->chunk_index, true, common::ErrorCode::None};
        return {};
    }

    if (const auto* finalize = std::get_if<FinalizeTransfer>(&request)) {
        const auto found = sessions_.find(finalize->transfer_id);
        if (found == sessions_.end()) return error(common::ErrorCode::InvalidState, "transfer session does not exist");
        auto& session = found->second;
        if (finalize->file_id != session.file_id) return error(common::ErrorCode::InvalidArgument, "file ID does not match transfer");
        if (session.state == TransferState::Failed) return error(common::ErrorCode::InvalidState, "failed transfer cannot be finalized");
        if (session.state == TransferState::Finalized || session.state == TransferState::Releasing) {
            response = FinalizeTransferAck{session.transfer_id, session.file_id, true, 0}; return {};
        }
        if (session.accepted_chunks.size() != session.total_chunks) {
            TransferSession candidate;
            try { candidate = session; } catch (const std::bad_alloc&) { return error(common::ErrorCode::ResourceExhausted, "unable to refresh transfer checkpoint"); }
            candidate.last_activity = std::chrono::steady_clock::now();
            candidate.last_activity_at = std::chrono::system_clock::now();
            const auto write_error = persist_locked(candidate);
            if (!write_error.ok()) return write_error;
            session = std::move(candidate);
            response = FinalizeTransferAck{session.transfer_id, session.file_id, false,
                session.total_chunks - session.accepted_chunks.size()};
            return error(common::ErrorCode::Conflict, "transfer has missing chunks");
        }
        if (session.state != TransferState::ReadyToFinalize)
            return error(common::ErrorCode::InvalidState, "invalid transfer state for finalization");
        std::string actual_hash;
        if (storage_ != nullptr) {
            const auto hash_error = storage_->sha256_file(finalize->transfer_id, finalize->file_id, actual_hash);
            if (!hash_error.ok()) return hash_error;
            if (session.expected_sha256 && !same_digest(actual_hash, *session.expected_sha256)) {
                TransferSession failed;
                try { failed = session; } catch (const std::bad_alloc&) { return error(common::ErrorCode::ResourceExhausted, "unable to persist failed transfer"); }
                failed.state = TransferState::Failed; failed.accepted_chunks.clear();
                failed.last_activity_at = std::chrono::system_clock::now();
                const auto write_error = persist_locked(failed);
                if (!write_error.ok()) return write_error;
                session = std::move(failed);
                return error(common::ErrorCode::IntegrityError, "whole-file SHA-256 does not match expected hash");
            }
        }
        TransferSession candidate;
        try { candidate = session; } catch (const std::bad_alloc&) { return error(common::ErrorCode::ResourceExhausted, "unable to persist finalized state"); }
        candidate.state = TransferState::Finalized;
        candidate.accepted_chunks.clear();
        candidate.finalized_sha256 = actual_hash.empty() ? std::optional<std::string>{} : std::optional<std::string>{actual_hash};
        candidate.last_activity = std::chrono::steady_clock::now();
        candidate.last_activity_at = std::chrono::system_clock::now();
        const auto write_error = persist_locked(candidate);
        if (!write_error.ok()) return write_error;
        session = std::move(candidate);
        response = FinalizeTransferAck{session.transfer_id, session.file_id, true, 0};
        return {};
    }

    if (const auto* abort = std::get_if<AbortTransfer>(&request)) {
        const auto found = sessions_.find(abort->transfer_id);
        if (found == sessions_.end()) return error(common::ErrorCode::InvalidState, "transfer session does not exist");
        if (found->second.file_id != abort->file_id) return error(common::ErrorCode::InvalidArgument, "file ID does not match transfer");
        if (found->second.state == TransferState::Finalized || found->second.state == TransferState::Releasing)
            return error(common::ErrorCode::InvalidState, "finalized staging file cannot be aborted");
        TransferSession failed;
        try { failed = found->second; } catch (const std::bad_alloc&) { return error(common::ErrorCode::ResourceExhausted, "unable to persist aborted state"); }
        failed.state = TransferState::Failed; failed.accepted_chunks.clear();
        failed.last_activity_at = std::chrono::system_clock::now();
        const auto write_error = persist_locked(failed);
        if (!write_error.ok()) return write_error;
        found->second = std::move(failed);
        const auto cleanup_error = cleanup_failed_locked(found);
        if (!cleanup_error.ok()) return cleanup_error;
        response = AbortTransferAck{abort->transfer_id, abort->file_id, true};
        return {};
    }
    return error(common::ErrorCode::ProtocolError, "message is not a transfer request");
}

std::optional<TransferState> TransferSessionStore::state(const std::string_view transfer_id) const {
    std::lock_guard lock{mutex_};
    const auto found = sessions_.find(std::string{transfer_id});
    if (found == sessions_.end()) return std::nullopt;
    return found->second.state;
}

std::optional<TransferStatus> TransferSessionStore::status(const std::string_view transfer_id) const {
    std::lock_guard lock{mutex_};
    const auto found = sessions_.find(std::string{transfer_id});
    if (found == sessions_.end()) return std::nullopt;
    const auto& session = found->second;
    std::uint64_t accepted = static_cast<std::uint64_t>(session.accepted_chunks.size());
    if (session.state == TransferState::Finalized || session.state == TransferState::Releasing) accepted = session.total_chunks;
    const auto public_state = session.state == TransferState::Releasing ? TransferState::Finalized : session.state;
    return TransferStatus{static_cast<std::uint8_t>(public_state), session.file_size, session.chunk_size,
        session.total_chunks, accepted, unix_milliseconds(session.last_activity_at)};
}

common::EngineError TransferSessionStore::begin_export(const std::string_view transfer_id,
    const std::string_view file_id, ExportMetadata& metadata) {
    std::lock_guard lock{mutex_};
    const auto found = sessions_.find(std::string{transfer_id});
    if (found == sessions_.end()) return error(common::ErrorCode::InvalidState, "finalized transfer does not exist");
    const auto& session = found->second;
    if (session.file_id != file_id) return error(common::ErrorCode::InvalidArgument, "file ID does not match transfer");
    if (session.state != TransferState::Finalized || !session.finalized_sha256)
        return error(common::ErrorCode::InvalidState, "only finalized transfers can be exported");
    ExportMetadata candidate;
    try {
        candidate = {session.transfer_id, session.file_id, *session.finalized_sha256, session.file_size};
        ++export_leases_[session.transfer_id];
        metadata = std::move(candidate);
    } catch (const std::bad_alloc&) {
        return error(common::ErrorCode::ResourceExhausted, "unable to acquire export lease");
    }
    return {};
}

common::EngineError TransferSessionStore::read_export_chunk(const std::string_view transfer_id,
    const std::string_view file_id, const std::uint64_t offset, const std::span<std::byte> bytes) {
    std::lock_guard lock{mutex_};
    const auto found = sessions_.find(std::string{transfer_id});
    const auto lease = export_leases_.find(std::string{transfer_id});
    if (found == sessions_.end() || lease == export_leases_.end() || lease->second == 0)
        return error(common::ErrorCode::InvalidState, "export lease is not active");
    const auto& session = found->second;
    if (session.file_id != file_id || session.state != TransferState::Finalized)
        return error(common::ErrorCode::InvalidArgument, "export identifiers or state changed");
    if (offset > session.file_size || bytes.size() > session.file_size - offset)
        return error(common::ErrorCode::InvalidArgument, "export range is outside the finalized file");
    if (storage_ == nullptr) return error(common::ErrorCode::InvalidState, "export storage is unavailable");
    return storage_->read_at(session.transfer_id, session.file_id, offset, bytes);
}

void TransferSessionStore::end_export(const std::string_view transfer_id, const std::string_view file_id) noexcept {
    std::lock_guard lock{mutex_};
    const auto session = std::find_if(sessions_.begin(), sessions_.end(), [transfer_id](const auto& entry) {
        return entry.first == transfer_id;
    });
    if (session == sessions_.end() || session->second.file_id != file_id) return;
    const auto lease = export_leases_.find(session->first);
    if (lease == export_leases_.end()) return;
    if (lease->second <= 1) export_leases_.erase(lease); else --lease->second;
}

common::EngineError TransferSessionStore::release_finalized(const std::string_view transfer_id,
    const std::string_view file_id, bool& removed) {
    std::lock_guard lock{mutex_};
    removed = false;
    const auto found = sessions_.find(std::string{transfer_id});
    if (found == sessions_.end()) { removed = true; return {}; }
    auto& session = found->second;
    if (session.file_id != file_id) return error(common::ErrorCode::InvalidArgument, "file ID does not match transfer");
    if (session.state != TransferState::Finalized && session.state != TransferState::Releasing)
        return error(common::ErrorCode::InvalidState, "only finalized transfers can be released");
    if (export_leases_.contains(session.transfer_id))
        return error(common::ErrorCode::Conflict, "finalized transfer has an active export lease");
    if (storage_ != nullptr) {
        if (session.state == TransferState::Finalized) {
            TransferSession releasing;
            try { releasing = session; } catch (const std::bad_alloc&) {
                return error(common::ErrorCode::ResourceExhausted, "unable to persist finalized release intent");
            }
            releasing.state = TransferState::Releasing;
            const auto persist_error = persist_locked(releasing);
            if (!persist_error.ok()) return persist_error;
            session = std::move(releasing);
        }
        auto result = storage_->remove_staging_file(session.transfer_id, session.file_id);
        if (!result.ok()) return result;
        result = storage_->remove_checkpoint(session.transfer_id, session.file_id);
        if (!result.ok()) return result;
    }
    total_expected_bytes_ -= session.file_size;
    sessions_.erase(found);
    removed = true;
    return {};
}

} // namespace relay::transfer
