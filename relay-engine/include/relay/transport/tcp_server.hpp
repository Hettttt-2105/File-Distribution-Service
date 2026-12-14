#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_set>
#include <vector>

#include "relay/engine/config.hpp"
#include "relay/transport/tcp_socket.hpp"
#include "relay/transport/authentication.hpp"
#include "relay/transfer/session.hpp"
#include "relay/storage/local_storage.hpp"

namespace relay::transport {

class TcpServer {
public:
    explicit TcpServer(engine::EngineConfig config = {},
                       std::optional<AuthenticationSecret> secret = std::nullopt);
    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    [[nodiscard]] common::EngineError start();
    [[nodiscard]] common::EngineError run();
    void stop() noexcept;

    [[nodiscard]] std::uint16_t bound_port() const noexcept;
    [[nodiscard]] bool is_running() const noexcept;

private:
    struct ClientWorker {
        std::thread thread;
        std::shared_ptr<std::atomic<bool>> finished;
    };
    [[nodiscard]] common::EngineError serve_client(TcpSocket& client);
    [[nodiscard]] common::EngineError authenticate_client(TcpSocket& client);

    engine::EngineConfig config_;
    std::optional<AuthenticationSecret> secret_;
    std::mutex nonce_mutex_;
    std::unordered_set<std::string> used_client_nonces_;
    std::unordered_set<std::string> used_server_nonces_;
    SocketRuntime runtime_;
    TcpListener listener_;
    storage::LocalStorage storage_;
    transfer::TransferSessionStore transfers_;
    std::mutex active_client_mutex_;
    std::vector<std::shared_ptr<TcpSocket>> active_clients_;
    std::vector<ClientWorker> client_workers_;
    std::atomic<bool> stop_requested_{false};
    std::atomic<bool> running_{false};
    std::uint16_t bound_port_{0};
};

} // namespace relay::transport
