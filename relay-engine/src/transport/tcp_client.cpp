#include "relay/transport/tcp_client.hpp"

#include "frame_io.hpp"

#include <chrono>
#include <algorithm>
#include <string>
#include <utility>
#include <openssl/crypto.h>

namespace relay::transport {

TcpClient::TcpClient(engine::EngineConfig config, std::optional<AuthenticationSecret> secret)
    : config_(std::move(config)), secret_(std::move(secret)) {}

TcpClient::~TcpClient() {
    disconnect();
    if (secret_) OPENSSL_cleanse(secret_->data(), secret_->size());
}

common::EngineError TcpClient::connect() {
    if (is_connected()) {
        return {};
    }
    if (config_.authenticated_service_mode && !secret_) {
        return {common::ErrorCode::InvalidConfiguration, "authenticated client mode requires a startup secret"};
    }
    const auto validation = config_.validate();
    if (!validation.ok()) {
        return validation;
    }
    const auto runtime_error = runtime_.initialize();
    if (!runtime_error.ok()) {
        return runtime_error;
    }
    auto error = socket_.connect(
        config_.host,
        config_.port,
        std::chrono::milliseconds{config_.connection_timeout_ms});
    if (!error.ok() || !secret_) return error;
    const auto fail_authentication = [this](common::EngineError failure) {
        socket_.shutdown();
        socket_.close();
        return failure;
    };
    AuthenticationNonce client_nonce{};
    error = generate_authentication_nonce(client_nonce);
    if (!error.ok()) return fail_authentication(error);
    Frame init;
    init.protocol_version = kAuthenticatedProtocolVersion;
    init.request_id = 0xf0000001U;
    init.operation = Operation::AuthInit;
    init.payload.assign(client_nonce.begin(), client_nonce.end());
    const auto timeout = std::chrono::seconds{2};
    error = detail::send_frame(socket_, init, config_.max_payload_bytes, timeout);
    if (!error.ok()) return fail_authentication(error);
    Frame challenge;
    FrameHeader header;
    error = detail::receive_frame(socket_, config_.max_payload_bytes, timeout, challenge, header);
    if (!error.ok()) return fail_authentication(error);
    if (challenge.protocol_version != kAuthenticatedProtocolVersion ||
        challenge.operation != Operation::AuthChallenge || challenge.request_id != init.request_id ||
        challenge.payload.size() != kAuthenticationNonceSize + 32) {
        return fail_authentication({common::ErrorCode::ProtocolError, "engine authentication challenge is malformed"});
    }
    AuthenticationNonce server_nonce{};
    std::copy_n(challenge.payload.begin(), server_nonce.size(), server_nonce.begin());
    if (!authentication_proof_matches(*secret_, "relay/engine-auth/server/v2", client_nonce, server_nonce,
                                      std::span<const std::byte>{challenge.payload}.subspan(server_nonce.size()))) {
        return fail_authentication({common::ErrorCode::ProtocolError, "engine authentication failed"});
    }
    AuthenticationProof client_proof{};
    error = authentication_proof(*secret_, "relay/node-auth/client/v2", client_nonce, server_nonce, client_proof);
    if (!error.ok()) return fail_authentication(error);
    Frame proof;
    proof.protocol_version = kAuthenticatedProtocolVersion;
    proof.request_id = init.request_id;
    proof.operation = Operation::AuthProof;
    proof.payload.assign(client_proof.begin(), client_proof.end());
    error = detail::send_frame(socket_, proof, config_.max_payload_bytes, timeout);
    if (!error.ok()) return fail_authentication(error);
    Frame confirmation;
    error = detail::receive_frame(socket_, config_.max_payload_bytes, timeout, confirmation, header);
    if (!error.ok()) return fail_authentication(error);
    if (confirmation.protocol_version != kAuthenticatedProtocolVersion || confirmation.operation != Operation::AuthOk ||
        confirmation.request_id != init.request_id ||
        !authentication_proof_matches(*secret_, "relay/engine-auth/complete/v2", client_nonce, server_nonce,
                                      confirmation.payload)) {
        return fail_authentication({common::ErrorCode::ProtocolError, "engine did not confirm client authentication"});
    }
    return {};
}

common::EngineError TcpClient::ping(const std::uint32_t request_id) {
    const auto connect_error = connect();
    if (!connect_error.ok()) {
        return connect_error;
    }
    Frame request;
    if (secret_) request.protocol_version = kAuthenticatedProtocolVersion;
    request.request_id = request_id;
    request.operation = Operation::Ping;
    return exchange(request, Operation::Pong, request_id);
}

common::EngineError TcpClient::request_shutdown(const std::uint32_t request_id) {
    const auto connect_error = connect();
    if (!connect_error.ok()) {
        return connect_error;
    }
    Frame request;
    if (secret_) request.protocol_version = kAuthenticatedProtocolVersion;
    request.request_id = request_id;
    request.operation = Operation::Shutdown;
    return exchange(request, Operation::Shutdown, request_id);
}

common::EngineError TcpClient::get_transfer_status(
    const std::string_view transfer_id, transfer::TransferStatusResponse& status, const std::uint32_t request_id) {
    if (!secret_) return {common::ErrorCode::InvalidState, "transfer status requires an authenticated engine connection"};
    const auto connect_error = connect();
    if (!connect_error.ok()) return connect_error;
    transfer::ApplicationMessage application_request = transfer::TransferStatusRequest{std::string{transfer_id}};
    Frame request;
    request.protocol_version = kAuthenticatedProtocolVersion;
    request.request_id = request_id;
    request.operation = transfer::opcode_for(application_request);
    auto error = transfer::encode_application_message(application_request, config_, request.payload);
    if (!error.ok()) return error;
    const auto timeout = std::chrono::milliseconds{config_.io_timeout_ms};
    error = detail::send_frame(socket_, request, config_.max_payload_bytes, timeout);
    if (!error.ok()) { disconnect(); return error; }
    Frame response;
    FrameHeader header;
    error = detail::receive_frame(socket_, config_.max_payload_bytes, timeout, response, header);
    if (!error.ok()) { disconnect(); return error; }
    if (response.protocol_version != kAuthenticatedProtocolVersion || response.request_id != request_id) {
        disconnect();
        return {common::ErrorCode::ProtocolError, "transfer status response correlation failed"};
    }
    transfer::ApplicationMessage decoded;
    error = transfer::decode_application_message(response.operation, response.payload, config_, decoded);
    if (!error.ok()) { disconnect(); return error; }
    if (auto* transfer_error = std::get_if<transfer::TransferError>(&decoded))
        return {transfer_error->error_code, transfer_error->message};
    const auto* result = std::get_if<transfer::TransferStatusResponse>(&decoded);
    if (result == nullptr) { disconnect(); return {common::ErrorCode::ProtocolError, "unexpected transfer status response"}; }
    if (result->transfer_id != transfer_id) {
        disconnect();
        return {common::ErrorCode::ProtocolError, "transfer status UUID does not match request"};
    }
    status = *result;
    return {};
}

common::EngineError TcpClient::exchange(
    const Frame& request,
    const Operation expected_response,
    const std::uint32_t expected_request_id) {
    const auto timeout = std::chrono::milliseconds{config_.io_timeout_ms};
    const auto send_error = detail::send_frame(socket_, request, config_.max_payload_bytes, timeout);
    if (!send_error.ok()) {
        return send_error;
    }

    Frame response;
    FrameHeader header;
    const auto receive_error = detail::receive_frame(
        socket_, config_.max_payload_bytes, timeout, response, header);
    if (!receive_error.ok()) {
        return receive_error;
    }
    if (response.request_id != expected_request_id) {
        return {common::ErrorCode::ProtocolError, "response request ID does not match request"};
    }
    if (response.operation == Operation::Error) {
        std::string message;
        if (!response.payload.empty()) {
            message.assign(reinterpret_cast<const char*>(response.payload.data()), response.payload.size());
        }
        return {response.error_code, message};
    }
    if (response.operation != expected_response) {
        return {common::ErrorCode::ProtocolError, "unexpected response opcode"};
    }
    return {};
}

void TcpClient::disconnect() noexcept {
    socket_.shutdown();
    socket_.close();
}

bool TcpClient::is_connected() const noexcept {
    return socket_.is_open();
}

} // namespace relay::transport
