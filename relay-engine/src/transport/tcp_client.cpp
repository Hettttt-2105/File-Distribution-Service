#include "relay/transport/tcp_client.hpp"

#include "frame_io.hpp"

#include <chrono>
#include <string>
#include <utility>

namespace relay::transport {

TcpClient::TcpClient(engine::EngineConfig config)
    : config_(std::move(config)) {}

common::EngineError TcpClient::connect() {
    if (is_connected()) {
        return {};
    }
    const auto validation = config_.validate();
    if (!validation.ok()) {
        return validation;
    }
    const auto runtime_error = runtime_.initialize();
    if (!runtime_error.ok()) {
        return runtime_error;
    }
    return socket_.connect(
        config_.host,
        config_.port,
        std::chrono::milliseconds{config_.connection_timeout_ms});
}

common::EngineError TcpClient::ping(const std::uint32_t request_id) {
    const auto connect_error = connect();
    if (!connect_error.ok()) {
        return connect_error;
    }
    Frame request;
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
    request.request_id = request_id;
    request.operation = Operation::Shutdown;
    return exchange(request, Operation::Shutdown, request_id);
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
