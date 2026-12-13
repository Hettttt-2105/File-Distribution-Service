#pragma once

#include "relay/engine/config.hpp"
#include "relay/transport/frame.hpp"
#include "relay/transport/tcp_socket.hpp"
#include "relay/transport/authentication.hpp"

#include <optional>

namespace relay::transport {

class TcpClient {
public:
    explicit TcpClient(engine::EngineConfig config = {},
                       std::optional<AuthenticationSecret> secret = std::nullopt);
    ~TcpClient();

    TcpClient(const TcpClient&) = delete;
    TcpClient& operator=(const TcpClient&) = delete;

    [[nodiscard]] common::EngineError connect();
    [[nodiscard]] common::EngineError ping(std::uint32_t request_id = 1);
    [[nodiscard]] common::EngineError request_shutdown(std::uint32_t request_id = 2);
    void disconnect() noexcept;
    [[nodiscard]] bool is_connected() const noexcept;

private:
    [[nodiscard]] common::EngineError exchange(
        const Frame& request,
        Operation expected_response,
        std::uint32_t expected_request_id);

    engine::EngineConfig config_;
    std::optional<AuthenticationSecret> secret_;
    SocketRuntime runtime_;
    TcpSocket socket_;
};

} // namespace relay::transport
