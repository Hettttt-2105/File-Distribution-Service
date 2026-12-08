#include "relay/common/error.hpp"

namespace relay::common {

std::string_view to_string(const ErrorCode code) noexcept {
    switch (code) {
    case ErrorCode::None: return "none";
    case ErrorCode::InvalidArgument: return "invalid_argument";
    case ErrorCode::InvalidConfiguration: return "invalid_configuration";
    case ErrorCode::InvalidState: return "invalid_state";
    case ErrorCode::ProtocolError: return "protocol_error";
    case ErrorCode::TransportError: return "transport_error";
    case ErrorCode::StorageError: return "storage_error";
    case ErrorCode::IntegrityError: return "integrity_error";
    case ErrorCode::Conflict: return "conflict";
    case ErrorCode::ResourceExhausted: return "resource_exhausted";
    case ErrorCode::Timeout: return "timeout";
    case ErrorCode::Disconnected: return "disconnected";
    case ErrorCode::NotImplemented: return "not_implemented";
    }
    return "unknown_error";
}

} // namespace relay::common
