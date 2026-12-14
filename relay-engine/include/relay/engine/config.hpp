#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "relay/common/error.hpp"

namespace relay::engine {

struct EngineConfig {
    static constexpr std::size_t kDefaultWorkerThreads = 4;
    static constexpr std::size_t kDefaultMaxFrameBytes = 8U * 1024U * 1024U;
    static constexpr std::size_t kDefaultMaxPayloadBytes = 1024U * 1024U;
    static constexpr std::uint64_t kDefaultMaxFileBytes = 2ULL * 1024ULL * 1024ULL * 1024ULL;
    static constexpr std::uint64_t kDefaultMaxTotalStagingBytes = 10ULL * 1024ULL * 1024ULL * 1024ULL;
    static constexpr std::size_t kDefaultMaxChunkBytes = 512U * 1024U;
    static constexpr std::uint64_t kDefaultMaxChunksPerTransfer = 20480;
    static constexpr std::size_t kDefaultMaxTransferSessions = 8;
    static constexpr std::size_t kDefaultMaxStagedFiles = 4096;
    static constexpr std::uint32_t kDefaultSessionInactivityTimeoutMs = 24U * 60U * 60U * 1000U;
    static constexpr std::size_t kDefaultMaxInvalidRequestsPerConnection = 8;

    std::size_t worker_threads{kDefaultWorkerThreads};
    std::size_t max_frame_bytes{kDefaultMaxFrameBytes};
    std::size_t max_payload_bytes{kDefaultMaxPayloadBytes};
    std::uint64_t max_file_bytes{kDefaultMaxFileBytes};
    std::uint64_t max_total_staging_bytes{kDefaultMaxTotalStagingBytes};
    std::size_t max_chunk_bytes{kDefaultMaxChunkBytes};
    std::uint64_t max_chunks_per_transfer{kDefaultMaxChunksPerTransfer};
    std::size_t max_transfer_sessions{kDefaultMaxTransferSessions};
    std::size_t max_staged_files{kDefaultMaxStagedFiles};
    std::uint32_t session_inactivity_timeout_ms{kDefaultSessionInactivityTimeoutMs};
    std::size_t max_invalid_requests_per_connection{kDefaultMaxInvalidRequestsPerConnection};
    std::string storage_root{"relay-data"};
    std::string host{"127.0.0.1"};
    std::uint16_t port{5056};
    std::uint32_t connection_timeout_ms{3000};
    // Allow bounded backpressure while exporting to a slow application-storage sink.
    std::uint32_t io_timeout_ms{30000};
    bool authenticated_service_mode{false};

    [[nodiscard]] common::EngineError validate() const;
};

} // namespace relay::engine
