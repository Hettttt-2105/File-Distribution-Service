#pragma once

#include "relay/common/error.hpp"
#include "relay/transport/frame.hpp"

#include <array>
#include <cstddef>
#include <span>
#include <string>

namespace relay::transport {

using AuthenticationSecret = std::array<std::byte, kAuthenticationSecretSize>;
using AuthenticationNonce = std::array<std::byte, kAuthenticationNonceSize>;
using AuthenticationProof = std::array<std::byte, 32>;

[[nodiscard]] common::EngineError generate_authentication_nonce(AuthenticationNonce& nonce);
[[nodiscard]] std::string authentication_nonce_fingerprint(const AuthenticationNonce& nonce);
[[nodiscard]] common::EngineError authentication_proof(
    const AuthenticationSecret& secret, const char* domain,
    const AuthenticationNonce& client_nonce, const AuthenticationNonce& server_nonce,
    AuthenticationProof& proof);
[[nodiscard]] bool authentication_proof_matches(
    const AuthenticationSecret& secret, const char* domain,
    const AuthenticationNonce& client_nonce, const AuthenticationNonce& server_nonce,
    std::span<const std::byte> received) noexcept;

} // namespace relay::transport
