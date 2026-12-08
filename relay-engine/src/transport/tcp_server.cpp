#include "relay/transport/tcp_server.hpp"

#include "frame_io.hpp"
#include "relay/transfer/protocol.hpp"

#include <chrono>
#include <string>
#include <utility>

namespace relay::transport {
namespace {
constexpr unsigned int kMaxConsecutiveApplicationErrors = 8;
}

TcpServer::TcpServer(engine::EngineConfig config)
    : config_(std::move(config)), storage_(config_.storage_root), transfers_(config_, &storage_) {}

TcpServer::~TcpServer() {
    stop();
    listener_.close();
}

common::EngineError TcpServer::start() {
    if (listener_.is_open()) {
        return {common::ErrorCode::InvalidState, "server is already started"};
    }

    const auto validation = config_.validate();
    if (!validation.ok()) {
        return validation;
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
    while (!stop_requested_.load()) {
        TcpSocket client;
        const auto accept_error = listener_.accept(client, std::chrono::milliseconds{100});
        if (accept_error.code == common::ErrorCode::Timeout) {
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
        const auto client_error = serve_client(client);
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

common::EngineError TcpServer::serve_client(TcpSocket& client) {
    const auto timeout = std::chrono::milliseconds{config_.io_timeout_ms};
    unsigned int consecutive_application_errors = 0;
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
            const auto error_frame = make_error_frame(request_id, receive_error.code, receive_error.message);
            (void)detail::send_frame(client, error_frame, config_.max_payload_bytes, timeout);
            return receive_error;
        }

        if (request.operation == Operation::Ping) {
            if (!request.payload.empty()) {
                const auto error_frame = make_error_frame(
                    request.request_id,
                    common::ErrorCode::InvalidArgument,
                    "PING payload must be empty");
                const auto send_error = detail::send_frame(client, error_frame, config_.max_payload_bytes, timeout);
                if (!send_error.ok()) {
                    return send_error;
                }
                continue;
            }

            Frame pong;
            pong.request_id = request.request_id;
            pong.operation = Operation::Pong;
            const auto send_error = detail::send_frame(client, pong, config_.max_payload_bytes, timeout);
            if (!send_error.ok()) {
                return send_error;
            }
            continue;
        }

        if (request.operation == Operation::Shutdown) {
            Frame shutdown_ack;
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
                application_error = transfers_.handle(application_request, application_response);
                if (!application_error.ok() &&
                    !std::holds_alternative<transfer::ChunkAck>(application_response) &&
                    !std::holds_alternative<transfer::FinalizeTransferAck>(application_response)) {
                    application_response = transfer::TransferError{application_error.code, application_error.message};
                }
            } else {
                application_response = transfer::TransferError{application_error.code, application_error.message};
            }
            if (application_error.ok()) consecutive_application_errors = 0;
            else ++consecutive_application_errors;

            Frame response;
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
            if (consecutive_application_errors >= kMaxConsecutiveApplicationErrors) return application_error;
            continue;
        }

        const auto error_frame = make_error_frame(
            request.request_id,
            common::ErrorCode::ProtocolError,
            "unsupported opcode for a client request");
        const auto send_error = detail::send_frame(client, error_frame, config_.max_payload_bytes, timeout);
        if (!send_error.ok()) {
            return send_error;
        }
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
