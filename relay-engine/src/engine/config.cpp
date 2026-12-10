#include "relay/engine/config.hpp"

#include <array>
#include <charconv>
#include <string>
#include <string_view>

namespace relay::engine {
namespace {

bool is_loopback_ipv4(const std::string_view host) {
    std::array<unsigned int, 4> octets{};
    std::size_t start = 0;

    for (std::size_t index = 0; index < octets.size(); ++index) {
        const std::size_t separator = host.find('.', start);
        const std::size_t end = separator == std::string_view::npos ? host.size() : separator;
        if (end == start) {
            return false;
        }

        unsigned int value = 0;
        const auto parsed = std::from_chars(host.data() + start, host.data() + end, value);
        if (parsed.ec != std::errc{} || parsed.ptr != host.data() + end || value > 255U) {
            return false;
        }
        octets[index] = value;

        if (index + 1 < octets.size()) {
            if (separator == std::string_view::npos) {
                return false;
            }
            start = separator + 1;
        } else if (separator != std::string_view::npos) {
            return false;
        }
    }

    return octets[0] == 127U;
}

} // namespace

common::EngineError EngineConfig::validate() const {
    if (worker_threads == 0 || worker_threads > 64) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "worker-threads must be between 1 and 64",
        };
    }

    constexpr std::size_t kMinimumFrameBytes = 1024;
    constexpr std::size_t kMaximumFrameBytes = 64U * 1024U * 1024U;
    if (max_frame_bytes < kMinimumFrameBytes || max_frame_bytes > kMaximumFrameBytes) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "max-frame-bytes must be between 1024 and 67108864",
        };
    }

    constexpr std::size_t kHeaderSize = 14;
    if (max_payload_bytes < 163) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "max-payload-bytes must be at least 163 for a chunk and complete BEGIN_TRANSFER metadata",
        };
    }
    if (max_payload_bytes > max_frame_bytes - kHeaderSize) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "max-payload-bytes must fit within max-frame-bytes",
        };
    }

    constexpr std::size_t kChunkMetadataOverhead = 162;
    if (max_file_bytes == 0 || max_total_staging_bytes < max_file_bytes || max_chunk_bytes == 0 ||
        max_payload_bytes <= kChunkMetadataOverhead ||
        max_chunk_bytes > max_payload_bytes - kChunkMetadataOverhead ||
        max_chunks_per_transfer == 0 || max_chunks_per_transfer > 1000000 ||
        max_transfer_sessions == 0 || max_transfer_sessions > 10000 ||
        max_staged_files < max_transfer_sessions || max_staged_files > 1000000 ||
        session_inactivity_timeout_ms == 0 || session_inactivity_timeout_ms > 30U * 24U * 60U * 60U * 1000U ||
        max_invalid_requests_per_connection == 0 || max_invalid_requests_per_connection > 1024 ||
        max_chunks_per_transfer > 262144ULL / max_transfer_sessions || storage_root.empty()) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "transfer resource limits are invalid or exceed the application message limit",
        };
    }

    if (!is_loopback_ipv4(host)) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "host must be an IPv4 loopback address in 127.0.0.0/8",
        };
    }

    if (connection_timeout_ms == 0 || connection_timeout_ms > 120000U) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "connection-timeout-ms must be between 1 and 120000",
        };
    }

    if (io_timeout_ms == 0 || io_timeout_ms > 120000U) {
        return {
            common::ErrorCode::InvalidConfiguration,
            "io-timeout-ms must be between 1 and 120000",
        };
    }

    return {};
}

} // namespace relay::engine
