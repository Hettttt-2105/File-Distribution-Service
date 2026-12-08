#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string_view>

#include "relay/common/error.hpp"

namespace relay::transport {

class TcpListener;

// Owns the platform socket runtime (WSAStartup/WSACleanup on Windows).
class SocketRuntime {
public:
    SocketRuntime() = default;
    ~SocketRuntime();

    SocketRuntime(const SocketRuntime&) = delete;
    SocketRuntime& operator=(const SocketRuntime&) = delete;

    [[nodiscard]] common::EngineError initialize();

private:
    bool initialized_{false};
};

// Move-only RAII TCP stream. Native SOCKET/fd types stay inside tcp_socket.cpp.
class TcpSocket {
public:
    TcpSocket() noexcept;
    ~TcpSocket();

    TcpSocket(const TcpSocket&) = delete;
    TcpSocket& operator=(const TcpSocket&) = delete;
    TcpSocket(TcpSocket&& other) noexcept;
    TcpSocket& operator=(TcpSocket&& other) noexcept;

    [[nodiscard]] common::EngineError connect(
        std::string_view host,
        std::uint16_t port,
        std::chrono::milliseconds timeout);

    [[nodiscard]] common::EngineError send_all(
        std::span<const std::byte> bytes,
        std::chrono::milliseconds timeout);

    [[nodiscard]] common::EngineError receive_exact(
        std::span<std::byte> bytes,
        std::chrono::milliseconds timeout);

    [[nodiscard]] common::EngineError receive_exact_until(
        std::span<std::byte> bytes,
        std::chrono::steady_clock::time_point deadline);

    void shutdown() noexcept;
    void close() noexcept;
    [[nodiscard]] bool is_open() const noexcept;

private:
    friend class TcpListener;
    struct Impl;
    explicit TcpSocket(std::unique_ptr<Impl> impl) noexcept;
    std::unique_ptr<Impl> impl_;
};

class TcpListener {
public:
    TcpListener();
    ~TcpListener();

    TcpListener(const TcpListener&) = delete;
    TcpListener& operator=(const TcpListener&) = delete;

    [[nodiscard]] common::EngineError listen(
        std::string_view host,
        std::uint16_t port,
        std::uint16_t& bound_port);

    [[nodiscard]] common::EngineError accept(
        TcpSocket& client,
        std::chrono::milliseconds timeout);

    void close() noexcept;
    [[nodiscard]] bool is_open() const noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace relay::transport
