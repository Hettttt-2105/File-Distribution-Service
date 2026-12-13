#include "relay/transport/authentication.hpp"

#include <array>
#include <cstring>
#include <string_view>

#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <openssl/sha.h>

namespace relay::transport {
namespace {
constexpr std::string_view kContext = "relay-loopback-tcp";
}

common::EngineError generate_authentication_nonce(AuthenticationNonce& nonce) {
    if (RAND_bytes(reinterpret_cast<unsigned char*>(nonce.data()), static_cast<int>(nonce.size())) != 1)
        return {common::ErrorCode::TransportError, "secure nonce generation failed"};
    return {};
}

std::string authentication_nonce_fingerprint(const AuthenticationNonce& nonce) {
    std::array<unsigned char, SHA256_DIGEST_LENGTH> digest{};
    if (SHA256(reinterpret_cast<const unsigned char*>(nonce.data()), nonce.size(), digest.data()) == nullptr) return {};
    constexpr char hex[] = "0123456789abcdef";
    std::string result(digest.size() * 2, '0');
    for (std::size_t index = 0; index < digest.size(); ++index) {
        result[index * 2] = hex[digest[index] >> 4U];
        result[index * 2 + 1] = hex[digest[index] & 0x0fU];
    }
    return result;
}

common::EngineError authentication_proof(
    const AuthenticationSecret& secret, const char* domain,
    const AuthenticationNonce& client_nonce, const AuthenticationNonce& server_nonce,
    AuthenticationProof& proof) {
    if (domain == nullptr) return {common::ErrorCode::InvalidArgument, "authentication domain is required"};
    const std::string_view label{domain};
    std::array<unsigned char, 256> transcript{};
    const auto label_size = label.size();
    if (label_size + 1 + 1 + 32 + 32 + 2 + kContext.size() > transcript.size())
        return {common::ErrorCode::InvalidArgument, "authentication transcript is too large"};
    std::size_t offset = 0;
    std::memcpy(transcript.data() + offset, label.data(), label_size); offset += label_size;
    transcript[offset++] = 0;
    transcript[offset++] = kAuthenticatedProtocolVersion;
    std::memcpy(transcript.data() + offset, client_nonce.data(), client_nonce.size()); offset += client_nonce.size();
    std::memcpy(transcript.data() + offset, server_nonce.data(), server_nonce.size()); offset += server_nonce.size();
    transcript[offset++] = static_cast<unsigned char>((kContext.size() >> 8U) & 0xffU);
    transcript[offset++] = static_cast<unsigned char>(kContext.size() & 0xffU);
    std::memcpy(transcript.data() + offset, kContext.data(), kContext.size()); offset += kContext.size();
    unsigned int output_size = 0;
    if (HMAC(EVP_sha256(), secret.data(), static_cast<int>(secret.size()), transcript.data(), offset,
             reinterpret_cast<unsigned char*>(proof.data()), &output_size) == nullptr || output_size != proof.size())
        return {common::ErrorCode::TransportError, "authentication proof generation failed"};
    OPENSSL_cleanse(transcript.data(), transcript.size());
    return {};
}

bool authentication_proof_matches(
    const AuthenticationSecret& secret, const char* domain,
    const AuthenticationNonce& client_nonce, const AuthenticationNonce& server_nonce,
    const std::span<const std::byte> received) noexcept {
    if (received.size() != 32) return false;
    AuthenticationProof expected{};
    if (!authentication_proof(secret, domain, client_nonce, server_nonce, expected).ok()) return false;
    return CRYPTO_memcmp(expected.data(), received.data(), expected.size()) == 0;
}

} // namespace relay::transport
