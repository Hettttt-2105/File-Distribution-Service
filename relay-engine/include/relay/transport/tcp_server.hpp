#pragma once

#include <atomic>
#include <mutex>

#include "relay/engine/config.hpp"
#include "relay/transport/tcp_socket.hpp"
#include "relay/transfer/session.hpp"
#include "relay/storage/local_storage.hpp"

namespace relay::transport {

class TcpServer {
public:
    explicit TcpServer(engine::EngineConfig config = {});
    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    [[nodiscard]] common::EngineError start();
    [[nodiscard]] common::EngineError run();
    void stop() noexcept;

    [[nodiscard]] std::uint16_t bound_port() const noexcept;
    [[nodiscard]] bool is_running() const noexcept;

private:
    [[nodiscard]] common::EngineError serve_client(TcpSocket& client);

    engine::EngineConfig config_;
    SocketRuntime runtime_;
    TcpListener listener_;
    storage::LocalStorage storage_;
    transfer::TransferSessionStore transfers_;
    std::mutex active_client_mutex_;
    TcpSocket* active_client_{nullptr};
    std::atomic<bool> stop_requested_{false};
    std::atomic<bool> running_{false};
    std::uint16_t bound_port_{0};
};

} // namespace relay::transport
