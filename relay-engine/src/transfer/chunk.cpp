#include "relay/transfer/chunk.hpp"

#include <algorithm>
#include <cctype>

namespace relay::transfer {

common::EngineError validate_chunk_metadata(
    const ChunkMetadata& chunk,
    const std::uint64_t file_size,
    const std::size_t max_chunk_bytes) {
    if (chunk.size == 0) {
        return {common::ErrorCode::InvalidArgument, "chunk size must be greater than zero"};
    }
    if (max_chunk_bytes == 0 || chunk.size > max_chunk_bytes) {
        return {common::ErrorCode::InvalidArgument, "chunk size exceeds the configured limit"};
    }
    if (chunk.offset > file_size || chunk.size > file_size - chunk.offset) {
        return {common::ErrorCode::InvalidArgument, "chunk range exceeds the file size"};
    }
    if (chunk.expected_sha256.size() != 64 ||
        !std::all_of(chunk.expected_sha256.begin(), chunk.expected_sha256.end(), [](const char value) {
            const auto byte = static_cast<unsigned char>(value);
            return std::isxdigit(byte) != 0;
        })) {
        return {common::ErrorCode::InvalidArgument, "expected SHA-256 must contain 64 hexadecimal characters"};
    }

    return {};
}

} // namespace relay::transfer
