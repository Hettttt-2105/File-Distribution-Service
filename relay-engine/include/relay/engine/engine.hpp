#pragma once

#include "relay/engine/config.hpp"

namespace relay::engine {

enum class EngineState {
    Created,
    Running,
    Stopped,
};

class Engine {
public:
    explicit Engine(EngineConfig config = {});

    [[nodiscard]] common::EngineError start();
    void stop() noexcept;

    [[nodiscard]] EngineState state() const noexcept;
    [[nodiscard]] const EngineConfig& config() const noexcept;

private:
    EngineConfig config_;
    EngineState state_{EngineState::Created};
};

} // namespace relay::engine
