#include "relay/common/version.hpp"
#include "relay/engine/engine.hpp"
#include "relay/transport/tcp_client.hpp"
#include "relay/transport/tcp_server.hpp"
#include "relay/transport/authentication.hpp"

#include <charconv>
#include <iostream>
#include <array>
#include <optional>
#include <openssl/crypto.h>
#ifdef _WIN32
#include <cstdio>
#include <fcntl.h>
#include <io.h>
#endif
#include <string_view>

namespace {

bool parse_size(const std::string_view text, std::size_t& value) {
    if (text.empty()) {
        return false;
    }

    std::size_t parsed = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), parsed);
    if (result.ec != std::errc{} || result.ptr != text.data() + text.size()) {
        return false;
    }

    value = parsed;
    return true;
}

void print_usage(const char* executable) {
    std::cerr << "Usage: " << executable
              << " [--version | --server | --service | --client [--shutdown]]"
                 " [--host 127.0.0.1] [--port N] [--worker-threads N]"
                 " [--max-frame-bytes N] [--max-payload-bytes N]"
                 " [--connection-timeout-ms N] [--io-timeout-ms N]"
                 " [--session-inactivity-timeout-ms N] [--max-staged-files N]"
                 " [--max-invalid-requests N] [--storage-root PATH]\n";
}

} // namespace

int main(const int argc, char* argv[]) {
    relay::engine::EngineConfig config;
    enum class Mode { Status, Server, Service, Client };
    Mode mode = Mode::Status;
    bool request_shutdown = false;

    for (int index = 1; index < argc; ++index) {
        const std::string_view argument{argv[index]};
        if (argument == "--version" && argc == 2) {
            std::cout << relay::common::kEngineName << ' '
                      << relay::common::kEngineVersion << '\n';
            return 0;
        }

        if (argument == "--help" && argc == 2) {
            print_usage(argv[0]);
            return 0;
        }
        if (argument == "--server" || argument == "--service" || argument == "--client") {
            if (mode != Mode::Status) {
                print_usage(argv[0]);
                return 2;
            }
            mode = argument == "--server" ? Mode::Server : argument == "--service" ? Mode::Service : Mode::Client;
            continue;
        }
        if (argument == "--shutdown") {
            request_shutdown = true;
            continue;
        }
        if ((argument == "--host" || argument == "--storage-root" || argument == "--port" ||
             argument == "--worker-threads" || argument == "--max-frame-bytes" ||
             argument == "--max-payload-bytes" || argument == "--connection-timeout-ms" ||
             argument == "--io-timeout-ms" || argument == "--session-inactivity-timeout-ms" ||
             argument == "--max-staged-files" || argument == "--max-invalid-requests") && index + 1 < argc) {
            const std::string_view value{argv[index + 1]};
            if (argument == "--host") {
                config.host = value;
                ++index;
                continue;
            }
            if (argument == "--storage-root") {
                config.storage_root = value;
                ++index;
                continue;
            }

            std::size_t parsed = 0;
            if (!parse_size(value, parsed)) {
                std::cerr << "Invalid configuration: " << argument << " must be a positive integer\n";
                return 2;
            }

            if (argument == "--worker-threads") {
                config.worker_threads = parsed;
            } else if (argument == "--max-frame-bytes") {
                config.max_frame_bytes = parsed;
            } else if (argument == "--max-payload-bytes") {
                config.max_payload_bytes = parsed;
            } else if (argument == "--connection-timeout-ms") {
                if (parsed > UINT32_MAX) {
                    std::cerr << "Invalid configuration: connection timeout is too large\n";
                    return 2;
                }
                config.connection_timeout_ms = static_cast<std::uint32_t>(parsed);
            } else if (argument == "--io-timeout-ms") {
                if (parsed > UINT32_MAX) {
                    std::cerr << "Invalid configuration: I/O timeout is too large\n";
                    return 2;
                }
                config.io_timeout_ms = static_cast<std::uint32_t>(parsed);
            } else if (argument == "--session-inactivity-timeout-ms") {
                if (parsed > UINT32_MAX) {
                    std::cerr << "Invalid configuration: session inactivity timeout is too large\n";
                    return 2;
                }
                config.session_inactivity_timeout_ms = static_cast<std::uint32_t>(parsed);
            } else if (argument == "--max-staged-files") {
                config.max_staged_files = parsed;
            } else if (argument == "--max-invalid-requests") {
                config.max_invalid_requests_per_connection = parsed;
            } else {
                if (parsed > UINT16_MAX) {
                    std::cerr << "Invalid configuration: port must be between 0 and 65535\n";
                    return 2;
                }
                config.port = static_cast<std::uint16_t>(parsed);
            }
            ++index;
            continue;
        }

        print_usage(argv[0]);
        return 2;
    }

    if (request_shutdown && mode != Mode::Client) {
        std::cerr << "Invalid configuration: --shutdown requires --client\n";
        return 2;
    }

    std::optional<relay::transport::AuthenticationSecret> service_secret;
    if (mode == Mode::Service) {
        config.authenticated_service_mode = true;
#ifdef _WIN32
        if (_setmode(_fileno(stdin), _O_BINARY) == -1) {
            std::cerr << "Service startup failed: cannot set startup-secret pipe to binary mode\n";
            return 2;
        }
#endif
        relay::transport::AuthenticationSecret secret{};
        std::cin.read(reinterpret_cast<char*>(secret.data()), static_cast<std::streamsize>(secret.size()));
        if (std::cin.gcount() != static_cast<std::streamsize>(secret.size())) {
            std::cerr << "Service startup failed: missing startup secret on stdin\n";
            return 2;
        }
        if (std::cin.peek() != std::char_traits<char>::eof()) {
            OPENSSL_cleanse(secret.data(), secret.size());
            std::cerr << "Service startup failed: stdin must contain exactly one startup secret\n";
            return 2;
        }
        service_secret = secret;
        OPENSSL_cleanse(secret.data(), secret.size());
    }

    relay::engine::Engine engine{config};
    const auto error = engine.start();
    if (!error.ok()) {
        std::cerr << "Invalid configuration (" << relay::common::to_string(error.code)
                  << "): " << error.message << '\n';
        return 2;
    }

    if (mode == Mode::Server || mode == Mode::Service) {
        relay::transport::TcpServer server{config, service_secret};
        if (service_secret) OPENSSL_cleanse(service_secret->data(), service_secret->size());
        const auto start_error = server.start();
        if (!start_error.ok()) {
            engine.stop();
            std::cerr << "Server error (" << relay::common::to_string(start_error.code)
                      << "): " << start_error.message << '\n';
            return 1;
        }
        if (mode == Mode::Service) {
            std::cout << "RELAY_ENGINE_READY " << server.bound_port() << std::endl;
        } else {
            std::cout << "Relay Engine " << relay::common::kEngineVersion
                      << " listening on " << config.host << ':' << server.bound_port() << std::endl;
        }
        const auto run_error = server.run();
        engine.stop();
        if (!run_error.ok()) {
            std::cerr << "Server error (" << relay::common::to_string(run_error.code)
                      << "): " << run_error.message << '\n';
            return 1;
        }
        std::cout << "Server stopped cleanly\n";
        return 0;
    }

    if (mode == Mode::Client) {
        if (config.port == 0) {
            std::cerr << "Invalid configuration: client port must be between 1 and 65535\n";
            engine.stop();
            return 2;
        }
        relay::transport::TcpClient client{config};
        const auto client_error = request_shutdown
            ? client.request_shutdown()
            : client.ping();
        client.disconnect();
        engine.stop();
        if (!client_error.ok()) {
            std::cerr << "Client error (" << relay::common::to_string(client_error.code)
                      << "): " << client_error.message << '\n';
            return 1;
        }
        std::cout << (request_shutdown ? "Shutdown acknowledged" : "PONG received; request ID validated") << '\n';
        return 0;
    }

    std::cout << relay::common::kEngineName << ' ' << relay::common::kEngineVersion << '\n'
              << "Status: ready (no network listener)\n"
              << "Worker threads: " << config.worker_threads << '\n'
              << "Maximum frame bytes: " << config.max_frame_bytes << '\n';

    engine.stop();
    return 0;
}
