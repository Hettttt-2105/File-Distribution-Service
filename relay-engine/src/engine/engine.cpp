#include "relay/engine/engine.hpp"

namespace relay::engine {

Engine::Engine(EngineConfig config)
    : config_(config) {}

common::EngineError Engine::start() {
    if (state_ != EngineState::Created) {
        return {
            common::ErrorCode::InvalidState,
            "engine can only be started from the created state",
        };
    }

    const auto validation = config_.validate();
    if (!validation.ok()) {
        return validation;
    }

    state_ = EngineState::Running;
    return {};
}

void Engine::stop() noexcept {
    if (state_ == EngineState::Running) {
        state_ = EngineState::Stopped;
    }
}

EngineState Engine::state() const noexcept {
    return state_;
}

const EngineConfig& Engine::config() const noexcept {
    return config_;
}

} // namespace relay::engine
