#include "relay/transport/tcp_socket.hpp"

#include <algorithm>
#include <chrono>
#include <climits>
#include <limits>
#include <string>
#include <utility>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace relay::transport {
namespace {

#ifdef _WIN32
using NativeSocket = SOCKET;
constexpr NativeSocket kInvalidSocket = INVALID_SOCKET;
using SocketLength = int;

int last_socket_error() { return WSAGetLastError(); }
bool is_interrupted(const int error) { return error == WSAEINTR; }
bool is_would_block(const int error) {
    return error == WSAEWOULDBLOCK || error == WSAEINPROGRESS || error == WSAEALREADY;
}
void close_native_socket(const NativeSocket socket) {
    if (socket != kInvalidSocket) {
        closesocket(socket);
    }
}
#else
using NativeSocket = int;
constexpr NativeSocket kInvalidSocket = -1;
using SocketLength = socklen_t;

int last_socket_error() { return errno; }
bool is_interrupted(const int error) { return error == EINTR; }
bool is_would_block(const int error) {
    return error == EAGAIN || error == EWOULDBLOCK || error == EINPROGRESS;
}
void close_native_socket(const NativeSocket socket) {
    if (socket != kInvalidSocket) {
        ::close(socket);
    }
}
#endif

std::string socket_error_message(const char* operation, const int error) {
    return std::string(operation) + " failed (socket error " + std::to_string(error) + ")";
}

common::EngineError transport_error(const char* operation, const int error) {
    return {common::ErrorCode::TransportError, socket_error_message(operation, error)};
}

common::EngineError wait_until_ready(
    const NativeSocket socket,
    const bool write_ready,
    const std::chrono::steady_clock::time_point deadline) {
    for (;;) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            return {common::ErrorCode::Timeout, "socket operation timed out"};
        }

        auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(deadline - now);
        if (remaining.count() <= 0) {
            remaining = std::chrono::microseconds{1};
        }
#ifdef _WIN32
        timeval timeout{};
        timeout.tv_sec = static_cast<long>(remaining.count() / 1000000);
        timeout.tv_usec = static_cast<long>(remaining.count() % 1000000);
        fd_set read_set;
        fd_set write_set;
        FD_ZERO(&read_set);
        FD_ZERO(&write_set);
        if (write_ready) {
            FD_SET(socket, &write_set);
        } else {
            FD_SET(socket, &read_set);
        }

        const int ready = select(0, &read_set, &write_set, nullptr, &timeout);
#else
        const auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining + std::chrono::microseconds{999});
        pollfd descriptor{socket, static_cast<short>(write_ready ? POLLOUT : POLLIN), 0};
        const int ready = ::poll(&descriptor, 1, static_cast<int>(std::min<std::int64_t>(remaining_ms.count(), INT_MAX)));
#endif
        if (ready > 0) {
            return {};
        }
        if (ready == 0) {
            return {common::ErrorCode::Timeout, "socket operation timed out"};
        }

        const int error = last_socket_error();
        if (is_interrupted(error)) {
            continue;
        }
        return transport_error(
#ifdef _WIN32
            "select",
#else
            "poll",
#endif
            error);
    }
}

bool set_non_blocking(const NativeSocket socket, const bool enabled, int& error) {
#ifdef _WIN32
    u_long mode = enabled ? 1UL : 0UL;
    if (ioctlsocket(socket, static_cast<long>(FIONBIO), &mode) == SOCKET_ERROR) {
        error = last_socket_error();
        return false;
    }
#else
    const int flags = fcntl(socket, F_GETFL, 0);
    if (flags < 0 || fcntl(socket, F_SETFL, enabled ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK)) < 0) {
        error = last_socket_error();
        return false;
    }
#endif
    return true;
}

bool parse_loopback_ipv4(const std::string_view host, in_addr& address) {
    const std::string terminated_host{host};
#ifdef _WIN32
    const bool parsed = InetPtonA(AF_INET, terminated_host.c_str(), &address) == 1;
#else
    const bool parsed = inet_pton(AF_INET, terminated_host.c_str(), &address) == 1;
#endif
    return parsed && (ntohl(address.s_addr) & 0xff000000U) == 0x7f000000U;
}

} // namespace

struct TcpSocket::Impl {
    NativeSocket socket{kInvalidSocket};
};

struct TcpListener::Impl {
    NativeSocket socket{kInvalidSocket};
};

TcpListener::TcpListener() = default;

SocketRuntime::~SocketRuntime() {
#ifdef _WIN32
    if (initialized_) {
        WSACleanup();
    }
#endif
}

common::EngineError SocketRuntime::initialize() {
    if (initialized_) {
        return {};
    }
#ifdef _WIN32
    WSADATA data{};
    const int result = WSAStartup(MAKEWORD(2, 2), &data);
    if (result != 0) {
        return transport_error("WSAStartup", result);
    }
#endif
    initialized_ = true;
    return {};
}

TcpSocket::TcpSocket() noexcept = default;

TcpSocket::TcpSocket(std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}

TcpSocket::~TcpSocket() {
    close();
}

TcpSocket::TcpSocket(TcpSocket&& other) noexcept = default;

TcpSocket& TcpSocket::operator=(TcpSocket&& other) noexcept {
    if (this != &other) {
        close();
        impl_ = std::move(other.impl_);
    }
    return *this;
}

common::EngineError TcpSocket::connect(
    const std::string_view host,
    const std::uint16_t port,
    const std::chrono::milliseconds timeout) {
    if (is_open()) {
        return {common::ErrorCode::InvalidState, "socket is already connected"};
    }
    if (timeout.count() <= 0 || port == 0) {
        return {common::ErrorCode::InvalidArgument, "connect requires a positive timeout and port"};
    }

    auto socket_impl = std::make_unique<Impl>();
    in_addr address{};
    if (!parse_loopback_ipv4(host, address)) {
        return {common::ErrorCode::InvalidArgument, "host must be an IPv4 loopback address"};
    }

    NativeSocket socket = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (socket == kInvalidSocket) {
        return transport_error("socket", last_socket_error());
    }

    int error = 0;
    if (!set_non_blocking(socket, true, error)) {
        close_native_socket(socket);
        return transport_error("set non-blocking", error);
    }

    sockaddr_in endpoint{};
    endpoint.sin_family = AF_INET;
    endpoint.sin_port = htons(port);
    endpoint.sin_addr = address;

    const int result = ::connect(socket, reinterpret_cast<const sockaddr*>(&endpoint), sizeof(endpoint));
#ifdef _WIN32
    const bool connect_pending = result == SOCKET_ERROR && is_would_block(last_socket_error());
#else
    const int connect_error = result < 0 ? last_socket_error() : 0;
    const bool connect_pending = result < 0 && (is_would_block(connect_error) || is_interrupted(connect_error));
#endif
    if (result != 0 && !connect_pending) {
        error = last_socket_error();
        close_native_socket(socket);
        return transport_error("connect", error);
    }

    if (connect_pending) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        const auto wait_error = wait_until_ready(socket, true, deadline);
        if (!wait_error.ok()) {
            close_native_socket(socket);
            return wait_error;
        }

        int socket_error = 0;
        SocketLength length = static_cast<SocketLength>(sizeof(socket_error));
        if (getsockopt(socket, SOL_SOCKET, SO_ERROR, reinterpret_cast<char*>(&socket_error), &length) != 0) {
            error = last_socket_error();
            close_native_socket(socket);
            return transport_error("getsockopt(SO_ERROR)", error);
        }
        if (socket_error != 0) {
            close_native_socket(socket);
            return transport_error("connect", socket_error);
        }
    }

    socket_impl->socket = socket;
    impl_ = std::move(socket_impl);
    return {};
}

common::EngineError TcpSocket::send_all(
    const std::span<const std::byte> bytes,
    const std::chrono::milliseconds timeout) {
    if (!is_open()) {
        return {common::ErrorCode::InvalidState, "socket is not connected"};
    }
    if (timeout.count() <= 0) {
        return {common::ErrorCode::InvalidArgument, "send timeout must be positive"};
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    std::size_t sent = 0;
    while (sent < bytes.size()) {
        const auto wait_error = wait_until_ready(impl_->socket, true, deadline);
        if (!wait_error.ok()) {
            return wait_error;
        }

        const std::size_t remaining = bytes.size() - sent;
#ifdef _WIN32
        const int amount = static_cast<int>(std::min<std::size_t>(remaining, static_cast<std::size_t>(std::numeric_limits<int>::max())));
        const int result = ::send(impl_->socket, reinterpret_cast<const char*>(bytes.data() + sent), amount, 0);
        if (result == SOCKET_ERROR) {
#else
        const std::size_t amount = remaining;
#ifdef MSG_NOSIGNAL
        const ssize_t result = ::send(impl_->socket, bytes.data() + sent, amount, MSG_NOSIGNAL);
#else
        const ssize_t result = ::send(impl_->socket, bytes.data() + sent, amount, 0);
#endif
        if (result < 0) {
#endif
            const int error = last_socket_error();
            if (is_interrupted(error) || is_would_block(error)) {
                continue;
            }
            if (
#ifdef _WIN32
                error == WSAECONNRESET || error == WSAESHUTDOWN
#else
                error == ECONNRESET || error == EPIPE
#endif
            ) {
                return {common::ErrorCode::Disconnected, "peer disconnected during send"};
            }
            return transport_error("send", error);
        }
        if (result == 0) {
            return {common::ErrorCode::Disconnected, "peer disconnected during send"};
        }
        sent += static_cast<std::size_t>(result);
    }
    return {};
}

common::EngineError TcpSocket::receive_exact(
    const std::span<std::byte> bytes,
    const std::chrono::milliseconds timeout) {
    if (!is_open()) {
        return {common::ErrorCode::InvalidState, "socket is not connected"};
    }
    if (timeout.count() <= 0) {
        return {common::ErrorCode::InvalidArgument, "receive timeout must be positive"};
    }

    return receive_exact_until(bytes, std::chrono::steady_clock::now() + timeout);
}

common::EngineError TcpSocket::receive_exact_until(
    const std::span<std::byte> bytes,
    const std::chrono::steady_clock::time_point deadline) {
    if (!is_open()) {
        return {common::ErrorCode::InvalidState, "socket is not connected"};
    }
    std::size_t received = 0;
    while (received < bytes.size()) {
        const auto wait_error = wait_until_ready(impl_->socket, false, deadline);
        if (!wait_error.ok()) {
            return wait_error;
        }

        const std::size_t remaining = bytes.size() - received;
#ifdef _WIN32
        const int amount = static_cast<int>(std::min<std::size_t>(remaining, static_cast<std::size_t>(std::numeric_limits<int>::max())));
        const int result = ::recv(impl_->socket, reinterpret_cast<char*>(bytes.data() + received), amount, 0);
        if (result == SOCKET_ERROR) {
#else
        const ssize_t result = ::recv(impl_->socket, bytes.data() + received, remaining, 0);
        if (result < 0) {
#endif
            const int error = last_socket_error();
            if (is_interrupted(error) || is_would_block(error)) {
                continue;
            }
            if (
#ifdef _WIN32
                error == WSAECONNRESET || error == WSAESHUTDOWN
#else
                error == ECONNRESET
#endif
            ) {
                return {common::ErrorCode::Disconnected, "peer disconnected during receive"};
            }
            return transport_error("recv", error);
        }
        if (result == 0) {
            return {common::ErrorCode::Disconnected, "peer closed the connection"};
        }
        received += static_cast<std::size_t>(result);
    }
    return {};
}

void TcpSocket::shutdown() noexcept {
    if (!is_open()) {
        return;
    }
#ifdef _WIN32
    ::shutdown(impl_->socket, SD_BOTH);
#else
    ::shutdown(impl_->socket, SHUT_RDWR);
#endif
}

void TcpSocket::close() noexcept {
    if (is_open()) {
        close_native_socket(impl_->socket);
        impl_->socket = kInvalidSocket;
    }
}

bool TcpSocket::is_open() const noexcept {
    return impl_ && impl_->socket != kInvalidSocket;
}

TcpListener::~TcpListener() {
    close();
}

common::EngineError TcpListener::listen(
    const std::string_view host,
    const std::uint16_t port,
    std::uint16_t& bound_port) {
    close();

    auto listener_impl = std::make_unique<Impl>();
    in_addr address{};
    if (!parse_loopback_ipv4(host, address)) {
        return {common::ErrorCode::InvalidArgument, "listener host must be an IPv4 loopback address"};
    }

    NativeSocket socket = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (socket == kInvalidSocket) {
        return transport_error("socket", last_socket_error());
    }

    int reuse_address = 1;
#ifdef _WIN32
    if (setsockopt(socket, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, reinterpret_cast<const char*>(&reuse_address), sizeof(reuse_address)) != 0) {
#else
    if (setsockopt(socket, SOL_SOCKET, SO_REUSEADDR, &reuse_address, sizeof(reuse_address)) != 0) {
#endif
        const int error = last_socket_error();
        close_native_socket(socket);
        return transport_error("setsockopt(SO_REUSEADDR)", error);
    }

    sockaddr_in endpoint{};
    endpoint.sin_family = AF_INET;
    endpoint.sin_port = htons(port);
    endpoint.sin_addr = address;
    if (::bind(socket, reinterpret_cast<const sockaddr*>(&endpoint), sizeof(endpoint)) != 0) {
        const int error = last_socket_error();
        close_native_socket(socket);
        return transport_error("bind", error);
    }
    if (::listen(socket, SOMAXCONN) != 0) {
        const int error = last_socket_error();
        close_native_socket(socket);
        return transport_error("listen", error);
    }

    int nonblocking_error = 0;
    if (!set_non_blocking(socket, true, nonblocking_error)) {
        close_native_socket(socket);
        return transport_error("set listener non-blocking", nonblocking_error);
    }

    sockaddr_in actual_endpoint{};
    SocketLength actual_length = static_cast<SocketLength>(sizeof(actual_endpoint));
    if (getsockname(socket, reinterpret_cast<sockaddr*>(&actual_endpoint), &actual_length) != 0) {
        const int error = last_socket_error();
        close_native_socket(socket);
        return transport_error("getsockname", error);
    }

    listener_impl->socket = socket;
    impl_ = std::move(listener_impl);
    bound_port = ntohs(actual_endpoint.sin_port);
    return {};
}

common::EngineError TcpListener::accept(
    TcpSocket& client,
    const std::chrono::milliseconds timeout) {
    if (!is_open()) {
        return {common::ErrorCode::InvalidState, "listener is not open"};
    }
    if (timeout.count() <= 0) {
        return {common::ErrorCode::InvalidArgument, "accept timeout must be positive"};
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (;;) {
        const auto wait_error = wait_until_ready(impl_->socket, false, deadline);
        if (!wait_error.ok()) {
            return wait_error;
        }

        auto accepted_impl = std::make_unique<TcpSocket::Impl>();
        sockaddr_in peer{};
        SocketLength peer_length = static_cast<SocketLength>(sizeof(peer));
        const NativeSocket accepted = ::accept(
            impl_->socket,
            reinterpret_cast<sockaddr*>(&peer),
            &peer_length);
        if (accepted == kInvalidSocket) {
            const int error = last_socket_error();
            if (is_interrupted(error) || is_would_block(error)) {
                continue;
            }
            return transport_error("accept", error);
        }

        int error = 0;
        if (!set_non_blocking(accepted, true, error)) {
            close_native_socket(accepted);
            return transport_error("set accepted socket non-blocking", error);
        }

        accepted_impl->socket = accepted;
        client = TcpSocket{std::move(accepted_impl)};
        return {};
    }
}

void TcpListener::close() noexcept {
    if (is_open()) {
        close_native_socket(impl_->socket);
        impl_->socket = kInvalidSocket;
    }
}

bool TcpListener::is_open() const noexcept {
    return impl_ && impl_->socket != kInvalidSocket;
}

} // namespace relay::transport
