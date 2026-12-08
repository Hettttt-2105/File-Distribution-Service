#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "relay/common/error.hpp"

namespace relay::transfer {

struct ChunkMetadata {
    std::uint64_t index{0};
    std::uint64_t offset{0};
    std::size_t size{0};
    std::string expected_sha256;
};

// Validates chunk metadata only; it does not hash, schedule, or write a chunk.
[[nodiscard]] common::EngineError validate_chunk_metadata(
    const ChunkMetadata& chunk,
    std::uint64_t file_size,
    std::size_t max_chunk_bytes);

} // namespace relay::transfer
