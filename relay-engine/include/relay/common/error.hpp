#pragma once

#include <string>
#include <string_view>

namespace relay::common {

enum class ErrorCode {
    None,
    InvalidArgument,
    InvalidConfiguration,
    InvalidState,
    ProtocolError,
    TransportError,
    StorageError,
    IntegrityError,
    Conflict,
    ResourceExhausted,
    Timeout,
    Disconnected,
    NotImplemented,
};

struct EngineError {
    ErrorCode code{ErrorCode::None};
    std::string message;

    [[nodiscard]] bool ok() const noexcept { return code == ErrorCode::None; }
    [[nodiscard]] explicit operator bool() const noexcept { return !ok(); }
};

[[nodiscard]] std::string_view to_string(ErrorCode code) noexcept;

} // namespace relay::common
