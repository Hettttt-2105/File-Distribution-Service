#pragma once

#include "relay/common/error.hpp"
#include "relay/transport/frame.hpp"

namespace relay::transport {

// Platform-specific transports will implement this boundary later.
class ITransport {
public:
    virtual ~ITransport() = default;

    [[nodiscard]] virtual common::EngineError send(const Frame& frame) = 0;
    [[nodiscard]] virtual common::EngineError receive(Frame& frame) = 0;
};

} // namespace relay::transport
