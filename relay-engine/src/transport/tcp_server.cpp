#include "relay/transport/tcp_server.hpp"

#include "frame_io.hpp"
#include "relay/transfer/protocol.hpp"

#include <chrono>
#include <algorithm>
#include <iostream>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <openssl/crypto.h>

namespace relay::transport {
namespace {
bool read_id_pair(const std::vector<std::byte>& payload, std::string& transfer, std::string& file) {
    if (payload.size() < 76 || payload.size() != 76 || payload[0] != std::byte{0} || payload[1] != std::byte{36} ||
        payload[38] != std::byte{0} || payload[39] != std::byte{36}) return false;
    transfer.assign(reinterpret_cast<const char*>(payload.data() + 2), 36);
    file.assign(reinterpret_cast<const char*>(payload.data() + 40), 36);
    return transfer::valid_identifier(transfer) && transfer::valid_identifier(file);
}
void append_u16(std::vector<std::byte>& out, std::uint16_t value) {
    out.push_back(static_cast<std::byte>(value >> 8U)); out.push_back(static_cast<std::byte>(value));
}
void append_u32(std::vector<std::byte>& out, std::uint32_t value) {
    for (int shift = 24; shift >= 0; shift -= 8) out.push_back(static_cast<std::byte>(value >> shift));
}
void append_u64(std::vector<std::byte>& out, std::uint64_t value) {
    for (int shift = 56; shift >= 0; shift -= 8) out.push_back(static_cast<std::byte>(value >> shift));
}
void append_string(std::vector<std::byte>& out, std::string_view value) {
    append_u16(out, static_cast<std::uint16_t>(value.size()));
    const auto bytes = std::as_bytes(std::span{value.data(), value.size()});
    out.insert(out.end(), bytes.begin(), bytes.end());
}
}

TcpServer::TcpServer(engine::EngineConfig config, std::optional<AuthenticationSecret> secret)
    : config_(std::move(config)), secret_(std::move(secret)), storage_(config_.storage_root), transfers_(config_, &storage_) {}

TcpServer::~TcpServer() {
    stop();
    listener_.close();
    if (secret_) OPENSSL_cleanse(secret_->data(), secret_->size());
}

common::EngineError TcpServer::start() {
    if (listener_.is_open()) {
        return {common::ErrorCode::InvalidState, "server is already started"};
    }

    const auto validation = config_.validate();
    if (!validation.ok()) {
        return validation;
    }
    if (config_.authenticated_service_mode && !secret_) {
        return {common::ErrorCode::InvalidConfiguration, "authenticated service mode requires a startup secret"};
    }
    try {
        client_workers_.reserve(config_.worker_threads);
        active_clients_.reserve(config_.worker_threads);
    } catch (const std::bad_alloc&) {
        return {common::ErrorCode::ResourceExhausted, "unable to allocate bounded client worker slots"};
    }
    const auto lock_error = storage_.acquire_exclusive_root_lock();
    if (!lock_error.ok()) return lock_error;
    const auto recovery_error = transfers_.recover();
    if (!recovery_error.ok()) {
        return recovery_error;
    }
    const auto runtime_error = runtime_.initialize();
    if (!runtime_error.ok()) {
        return runtime_error;
    }

    bound_port_ = 0;
    const auto listen_error = listener_.listen(config_.host, config_.port, bound_port_);
    if (!listen_error.ok()) {
        bound_port_ = 0;
        return listen_error;
    }
    stop_requested_.store(false);
    return {};
}

common::EngineError TcpServer::run() {
    if (!listener_.is_open()) {
        return {common::ErrorCode::InvalidState, "server must be started before run"};
    }
    if (running_.exchange(true)) {
        return {common::ErrorCode::InvalidState, "server is already running"};
    }

    common::EngineError result;
    auto next_cleanup = std::chrono::steady_clock::now();
    while (!stop_requested_.load()) {
        for (auto it = client_workers_.begin(); it != client_workers_.end();) {
            if (it->finished->load()) {
                if (it->thread.joinable()) it->thread.join();
                it = client_workers_.erase(it);
            } else ++it;
        }
        TcpSocket client;
        const auto accept_error = listener_.accept(client, std::chrono::milliseconds{100});
        if (accept_error.code == common::ErrorCode::Timeout) {
            if (std::chrono::steady_clock::now() >= next_cleanup) {
                const auto cleanup_error = transfers_.cleanup_inactive();
                if (!cleanup_error.ok()) {
                    std::cerr << "Transfer cleanup failed: " << cleanup_error.message << '\n';
                }
                next_cleanup = std::chrono::steady_clock::now() + std::chrono::seconds{1};
            }
            continue;
        }
        if (!accept_error.ok()) {
            if (stop_requested_.load()) {
                break;
            }
            result = accept_error;
            break;
        }

        if (client_workers_.size() >= config_.worker_threads) {
            client.close();
            continue;
        }
        std::shared_ptr<TcpSocket> connection;
        std::shared_ptr<std::atomic<bool>> finished;
        try {
            connection = std::make_shared<TcpSocket>(std::move(client));
            finished = std::make_shared<std::atomic<bool>>(false);
            {
                std::lock_guard lock{active_client_mutex_};
                active_clients_.push_back(connection);
            }
            client_workers_.push_back({std::thread([this, connection, finished] {
                auto client_error = common::EngineError{};
                if (config_.authenticated_service_mode) client_error = authenticate_client(*connection);
                if (client_error.ok()) client_error = serve_client(*connection);
                if (!client_error.ok() && client_error.code != common::ErrorCode::Disconnected &&
                    client_error.code != common::ErrorCode::Timeout) connection->close();
                else connection->close();
                {
                    std::lock_guard lock{active_client_mutex_};
                    std::erase(active_clients_, connection);
                }
                finished->store(true);
            }), finished});
        } catch (...) {
            if (connection) connection->shutdown(); else client.close();
            std::lock_guard lock{active_client_mutex_};
            if (connection) std::erase(active_clients_, connection);
            result = {common::ErrorCode::ResourceExhausted, "unable to start bounded client worker"};
            break;
        }
    }

    stop();
    for (auto& worker : client_workers_) if (worker.thread.joinable()) worker.thread.join();
    client_workers_.clear();

    running_.store(false);
    return result;
}

common::EngineError TcpServer::authenticate_client(TcpSocket& client) {
    constexpr auto auth_timeout = std::chrono::seconds{2};
    const auto deadline = std::chrono::steady_clock::now() + auth_timeout;
    Frame init;
    FrameHeader header;
    auto error = detail::receive_frame(client, config_.max_payload_bytes, auth_timeout, init, header);
    if (!error.ok()) return error;
    if (init.protocol_version != kAuthenticatedProtocolVersion || init.operation != Operation::AuthInit ||
        init.payload.size() != kAuthenticationNonceSize) {
        return {common::ErrorCode::ProtocolError, "authentication handshake required"};
    }
    AuthenticationNonce client_nonce{};
    std::copy(init.payload.begin(), init.payload.end(), client_nonce.begin());
    const auto client_key = authentication_nonce_fingerprint(client_nonce);
    if (client_key.empty()) return {common::ErrorCode::TransportError, "nonce fingerprint calculation failed"};
    std::unique_lock nonce_lock{nonce_mutex_};
    if (used_client_nonces_.contains(client_key) || used_client_nonces_.size() >= 65536) {
        return {common::ErrorCode::ProtocolError, "authentication nonce was replayed or replay cache is full"};
    }
    used_client_nonces_.insert(client_key);

    AuthenticationNonce server_nonce{};
    error = generate_authentication_nonce(server_nonce);
    if (!error.ok()) return error;
    const auto server_key = authentication_nonce_fingerprint(server_nonce);
    if (server_key.empty()) return {common::ErrorCode::TransportError, "nonce fingerprint calculation failed"};
    if (used_server_nonces_.contains(server_key) || used_server_nonces_.size() >= 65536) {
        return {common::ErrorCode::ProtocolError, "authentication nonce replay cache is full"};
    }
    used_server_nonces_.insert(server_key);
    nonce_lock.unlock();
    AuthenticationProof server_proof{};
    error = authentication_proof(*secret_, "relay/engine-auth/server/v2", client_nonce, server_nonce, server_proof);
    if (!error.ok()) return error;
    Frame challenge;
    challenge.protocol_version = kAuthenticatedProtocolVersion;
    challenge.request_id = init.request_id;
    challenge.operation = Operation::AuthChallenge;
    challenge.payload.insert(challenge.payload.end(), server_nonce.begin(), server_nonce.end());
    challenge.payload.insert(challenge.payload.end(), server_proof.begin(), server_proof.end());
    error = detail::send_frame(client, challenge, config_.max_payload_bytes, auth_timeout);
    if (!error.ok()) return error;

    Frame proof_frame;
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
    if (remaining.count() <= 0) return {common::ErrorCode::Timeout, "authentication deadline expired"};
    error = detail::receive_frame(client, config_.max_payload_bytes, remaining, proof_frame, header);
    if (!error.ok()) return error;
    if (std::chrono::steady_clock::now() > deadline ||
        proof_frame.protocol_version != kAuthenticatedProtocolVersion ||
        proof_frame.operation != Operation::AuthProof || proof_frame.request_id != init.request_id ||
        !authentication_proof_matches(*secret_, "relay/node-auth/client/v2", client_nonce, server_nonce,
                                      proof_frame.payload)) {
        return {common::ErrorCode::ProtocolError, "authentication proof rejected"};
    }
    AuthenticationProof confirmation{};
    error = authentication_proof(*secret_, "relay/engine-auth/complete/v2", client_nonce, server_nonce, confirmation);
    if (!error.ok()) return error;
    Frame ok;
    ok.protocol_version = kAuthenticatedProtocolVersion;
    ok.request_id = init.request_id;
    ok.operation = Operation::AuthOk;
    ok.payload.assign(confirmation.begin(), confirmation.end());
    return detail::send_frame(client, ok, config_.max_payload_bytes, auth_timeout);
}

common::EngineError TcpServer::serve_client(TcpSocket& client) {
    const auto timeout = std::chrono::milliseconds{config_.io_timeout_ms};
    std::size_t consecutive_invalid_requests = 0;
    const auto send_rejection = [&](const Frame& frame) -> common::EngineError {
        ++consecutive_invalid_requests;
        const auto send_error = detail::send_frame(client, frame, config_.max_payload_bytes, timeout);
        if (!send_error.ok()) return send_error;
        if (consecutive_invalid_requests >= config_.max_invalid_requests_per_connection) {
            return {common::ErrorCode::ProtocolError, "too many consecutive invalid requests"};
        }
        return {};
    };
    while (!stop_requested_.load()) {
        Frame request;
        FrameHeader header;
        const auto receive_error = detail::receive_frame(
            client, config_.max_payload_bytes, timeout, request, header);
        if (!receive_error.ok()) {
            if (receive_error.code == common::ErrorCode::Disconnected) {
                return {};
            }

            const std::uint32_t request_id = header.request_id;
            auto error_frame = make_error_frame(request_id, receive_error.code, receive_error.message);
            if (config_.authenticated_service_mode) error_frame.protocol_version = kAuthenticatedProtocolVersion;
            (void)detail::send_frame(client, error_frame, config_.max_payload_bytes, timeout);
            return receive_error;
        }
        if (config_.authenticated_service_mode && request.protocol_version != kAuthenticatedProtocolVersion) {
            return {common::ErrorCode::ProtocolError, "protocol-v2 authenticated frame required"};
        }

        if (request.operation == Operation::Ping) {
            if (!request.payload.empty()) {
                auto error_frame = make_error_frame(
                    request.request_id,
                    common::ErrorCode::InvalidArgument,
                    "PING payload must be empty");
                error_frame.protocol_version = request.protocol_version;
                const auto rejection_error = send_rejection(error_frame);
                if (!rejection_error.ok()) return rejection_error;
                continue;
            }

            Frame pong;
            pong.protocol_version = request.protocol_version;
            pong.request_id = request.request_id;
            pong.operation = Operation::Pong;
            const auto send_error = detail::send_frame(client, pong, config_.max_payload_bytes, timeout);
            if (!send_error.ok()) {
                return send_error;
            }
            consecutive_invalid_requests = 0;
            continue;
        }

        if (request.operation == Operation::Shutdown) {
            Frame shutdown_ack;
            shutdown_ack.protocol_version = request.protocol_version;
            shutdown_ack.request_id = request.request_id;
            shutdown_ack.operation = Operation::Shutdown;
            const auto send_error = detail::send_frame(client, shutdown_ack, config_.max_payload_bytes, timeout);
            if (!send_error.ok()) {
                return send_error;
            }
            stop_requested_.store(true);
            return {};
        }

        if (request.operation == Operation::ExportRequest || request.operation == Operation::ReleaseFinalized) {
            if (!config_.authenticated_service_mode) {
                return {common::ErrorCode::ProtocolError, "artifact operations require authenticated service mode"};
            }
            std::string transfer_id, file_id;
            if (!read_id_pair(request.payload, transfer_id, file_id)) {
                auto rejected = make_error_frame(request.request_id, common::ErrorCode::ProtocolError,
                    "malformed artifact operation identifiers");
                rejected.protocol_version = request.protocol_version;
                const auto sent = detail::send_frame(client, rejected, config_.max_payload_bytes, timeout);
                if (!sent.ok()) return sent;
                if (++consecutive_invalid_requests >= config_.max_invalid_requests_per_connection)
                    return {common::ErrorCode::ProtocolError, "too many consecutive invalid requests"};
                continue;
            }
            if (request.operation == Operation::ReleaseFinalized) {
                bool removed = false;
                const auto result = transfers_.release_finalized(transfer_id, file_id, removed);
                Frame response; response.protocol_version = request.protocol_version; response.request_id = request.request_id;
                if (!result.ok()) {
                    transfer::ApplicationMessage error_message = transfer::TransferError{result.code, result.message};
                    response.operation = Operation::TransferError;
                    const auto encoded = transfer::encode_application_message(error_message, config_, response.payload);
                    if (!encoded.ok()) return encoded;
                    ++consecutive_invalid_requests;
                } else {
                    response.operation = Operation::ReleaseFinalizedAck;
                    append_string(response.payload, transfer_id); append_string(response.payload, file_id);
                    response.payload.push_back(removed ? std::byte{1} : std::byte{0});
                    consecutive_invalid_requests = 0;
                }
                const auto sent = detail::send_frame(client, response, config_.max_payload_bytes, timeout);
                if (!sent.ok()) return sent;
                if (consecutive_invalid_requests >= config_.max_invalid_requests_per_connection)
                    return {common::ErrorCode::ProtocolError, "too many consecutive invalid requests"};
                continue;
            }

            transfer::ExportMetadata metadata;
            const auto begin_error = transfers_.begin_export(transfer_id, file_id, metadata);
            if (!begin_error.ok()) {
                transfer::ApplicationMessage error_message = transfer::TransferError{begin_error.code, begin_error.message};
                Frame response; response.protocol_version = request.protocol_version; response.request_id = request.request_id;
                response.operation = Operation::TransferError;
                const auto encoded = transfer::encode_application_message(error_message, config_, response.payload);
                if (!encoded.ok()) return encoded;
                const auto sent = detail::send_frame(client, response, config_.max_payload_bytes, timeout);
                if (!sent.ok()) return sent;
                if (++consecutive_invalid_requests >= config_.max_invalid_requests_per_connection)
                    return {common::ErrorCode::ProtocolError, "too many consecutive invalid requests"};
                continue;
            }
            struct ExportLeaseGuard {
                transfer::TransferSessionStore& store; const std::string& transfer_id; const std::string& file_id;
                ~ExportLeaseGuard() { store.end_export(transfer_id, file_id); }
            } guard{transfers_, transfer_id, file_id};

            const auto chunk_size = std::min<std::uint32_t>(config_.max_chunk_bytes,
                config_.max_payload_bytes > 88 ? static_cast<std::uint32_t>(config_.max_payload_bytes - 88) : 0U);
            if (chunk_size == 0) return {common::ErrorCode::InvalidConfiguration, "payload limit is too small for export"};
            Frame meta; meta.protocol_version = request.protocol_version; meta.request_id = request.request_id;
            meta.operation = Operation::ExportMetadata;
            append_string(meta.payload, metadata.transfer_id); append_string(meta.payload, metadata.file_id);
            append_u64(meta.payload, metadata.file_size); append_u32(meta.payload, chunk_size); append_string(meta.payload, metadata.sha256);
            auto sent = detail::send_frame(client, meta, config_.max_payload_bytes, timeout);
            if (!sent.ok()) return sent;
            std::uint64_t offset = 0;
            while (offset < metadata.file_size && !stop_requested_.load()) {
                const auto count = static_cast<std::size_t>(std::min<std::uint64_t>(chunk_size, metadata.file_size - offset));
                std::vector<std::byte> bytes;
                try { bytes.resize(count); } catch (const std::bad_alloc&) {
                    return {common::ErrorCode::ResourceExhausted, "unable to allocate bounded export frame"};
                }
                const auto read_error = transfers_.read_export_chunk(transfer_id, file_id, offset, bytes);
                if (!read_error.ok()) {
                    transfer::ApplicationMessage error_message = transfer::TransferError{read_error.code, read_error.message};
                    Frame error_response; error_response.protocol_version = request.protocol_version;
                    error_response.request_id = request.request_id; error_response.operation = Operation::TransferError;
                    const auto encoded = transfer::encode_application_message(error_message, config_, error_response.payload);
                    if (!encoded.ok()) return encoded;
                    (void)detail::send_frame(client, error_response, config_.max_payload_bytes, timeout);
                    return read_error;
                }
                Frame chunk; chunk.protocol_version = request.protocol_version; chunk.request_id = request.request_id;
                chunk.operation = Operation::ExportChunk;
                append_string(chunk.payload, transfer_id); append_string(chunk.payload, file_id);
                append_u64(chunk.payload, offset); append_u32(chunk.payload, static_cast<std::uint32_t>(count));
                chunk.payload.insert(chunk.payload.end(), bytes.begin(), bytes.end());
                sent = detail::send_frame(client, chunk, config_.max_payload_bytes, timeout);
                if (!sent.ok()) return sent;
                offset += count;
            }
            if (stop_requested_.load()) return {common::ErrorCode::Disconnected, "export interrupted by shutdown"};
            Frame complete; complete.protocol_version = request.protocol_version; complete.request_id = request.request_id;
            complete.operation = Operation::ExportComplete;
            append_string(complete.payload, transfer_id); append_string(complete.payload, file_id);
            append_u64(complete.payload, metadata.file_size); append_string(complete.payload, metadata.sha256);
            sent = detail::send_frame(client, complete, config_.max_payload_bytes, timeout);
            if (!sent.ok()) return sent;
            Frame acknowledgment;
            FrameHeader acknowledgment_header;
            const auto acknowledgment_error = detail::receive_frame(client, config_.max_payload_bytes, timeout,
                acknowledgment, acknowledgment_header);
            if (!acknowledgment_error.ok()) return acknowledgment_error;
            std::vector<std::byte> expected_ack;
            append_string(expected_ack, transfer_id); append_string(expected_ack, file_id);
            append_u64(expected_ack, metadata.file_size); append_string(expected_ack, metadata.sha256);
            if (acknowledgment.protocol_version != kAuthenticatedProtocolVersion ||
                acknowledgment.operation != Operation::ExportAck || acknowledgment.request_id != request.request_id ||
                acknowledgment.payload != expected_ack)
                return {common::ErrorCode::ProtocolError, "export completion acknowledgement did not match the export"};
            Frame acknowledgment_reply; acknowledgment_reply.protocol_version = kAuthenticatedProtocolVersion;
            acknowledgment_reply.request_id = request.request_id; acknowledgment_reply.operation = Operation::ExportAckAck;
            acknowledgment_reply.payload = std::move(expected_ack);
            sent = detail::send_frame(client, acknowledgment_reply, config_.max_payload_bytes, timeout);
            if (!sent.ok()) return sent;
            consecutive_invalid_requests = 0;
            continue;
        }

        if (static_cast<std::uint8_t>(request.operation) >= static_cast<std::uint8_t>(Operation::BeginTransfer)) {
            transfer::ApplicationMessage application_request;
            transfer::ApplicationMessage application_response;
            auto application_error = transfer::decode_application_message(
                request.operation, request.payload, config_, application_request);
            if (application_error.ok()) {
                if (const auto* status_request = std::get_if<transfer::TransferStatusRequest>(&application_request)) {
                    if (!config_.authenticated_service_mode) {
                        application_error = {common::ErrorCode::ProtocolError,
                            "TRANSFER_STATUS requires an authenticated service connection"};
                        application_response = transfer::TransferError{application_error.code, application_error.message};
                    } else {
                        const auto status = transfers_.status(status_request->transfer_id);
                        if (status) {
                            application_response = transfer::TransferStatusResponse{status_request->transfer_id,
                                status->state, status->file_size, status->chunk_size, status->total_chunks,
                                status->accepted_chunks, status->last_activity_unix_ms};
                        } else {
                            application_response = transfer::TransferStatusResponse{status_request->transfer_id, 0, 0, 0, 0, 0, 0};
                        }
                    }
                } else {
                    application_error = transfers_.handle(application_request, application_response);
                }
                if (!application_error.ok() &&
                    !std::holds_alternative<transfer::ChunkAck>(application_response) &&
                    !std::holds_alternative<transfer::FinalizeTransferAck>(application_response)) {
                    application_response = transfer::TransferError{application_error.code, application_error.message};
                }
            } else {
                application_response = transfer::TransferError{application_error.code, application_error.message};
            }
            if (application_error.ok()) consecutive_invalid_requests = 0;
            else ++consecutive_invalid_requests;

            Frame response;
            response.protocol_version = request.protocol_version;
            response.request_id = request.request_id;
            response.operation = transfer::opcode_for(application_response);
            auto encode_error = transfer::encode_application_message(application_response, config_, response.payload);
            if (!encode_error.ok()) {
                application_response = transfer::TransferError{encode_error.code, encode_error.message};
                response.operation = transfer::opcode_for(application_response);
                encode_error = transfer::encode_application_message(application_response, config_, response.payload);
            }
            if (!encode_error.ok()) return encode_error;
            const auto send_error = detail::send_frame(client, response, config_.max_payload_bytes, timeout);
            if (!send_error.ok()) return send_error;
            if (consecutive_invalid_requests >= config_.max_invalid_requests_per_connection) return application_error;
            continue;
        }

        const auto error_frame = make_error_frame(
            request.request_id,
            common::ErrorCode::ProtocolError,
            "unsupported opcode for a client request");
        auto versioned_error = error_frame;
        versioned_error.protocol_version = request.protocol_version;
        const auto rejection_error = send_rejection(versioned_error);
        if (!rejection_error.ok()) return rejection_error;
    }
    return {};
}

void TcpServer::stop() noexcept {
    stop_requested_.store(true);
    std::lock_guard lock{active_client_mutex_};
    for (const auto& client : active_clients_) if (client) client->shutdown();
}

std::uint16_t TcpServer::bound_port() const noexcept {
    return bound_port_;
}

bool TcpServer::is_running() const noexcept {
    return running_.load();
}

} // namespace relay::transport
