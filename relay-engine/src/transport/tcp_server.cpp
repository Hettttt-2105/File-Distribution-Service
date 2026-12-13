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
#include <openssl/crypto.h>

namespace relay::transport {
namespace {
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

        {
            std::lock_guard lock{active_client_mutex_};
            active_client_ = &client;
        }
        auto client_error = common::EngineError{};
        if (config_.authenticated_service_mode) {
            client_error = authenticate_client(client);
            if (!client_error.ok() && !stop_requested_.load()) std::this_thread::sleep_for(std::chrono::milliseconds{100});
        }
        if (client_error.ok()) client_error = serve_client(client);
        {
            std::lock_guard lock{active_client_mutex_};
            active_client_ = nullptr;
        }
        if (!client_error.ok() && client_error.code != common::ErrorCode::Disconnected &&
            client_error.code != common::ErrorCode::Timeout) {
            // A malformed or disconnected client must not terminate the listener.
            client.close();
        }
    }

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
    if (active_client_ != nullptr) {
        active_client_->shutdown();
    }
}

std::uint16_t TcpServer::bound_port() const noexcept {
    return bound_port_;
}

bool TcpServer::is_running() const noexcept {
    return running_.load();
}

} // namespace relay::transport
