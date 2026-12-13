#include "relay/storage/local_storage.hpp"

#include "relay/transfer/protocol.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstring>
#include <limits>
#include <mutex>
#include <new>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <openssl/evp.h>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <aclapi.h>
#else
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/file.h>
#include <unistd.h>
#endif

namespace relay::storage {
namespace {

common::EngineError storage_error(std::string message) {
    return {common::ErrorCode::StorageError, std::move(message)};
}

std::string native_error(const char* action, unsigned long code) {
    return std::string(action) + " failed (OS error " + std::to_string(code) + ")";
}

#ifndef _WIN32
bool owner_only_directory(const struct stat& status) noexcept {
    return S_ISDIR(status.st_mode) && status.st_uid == ::geteuid() &&
           (status.st_mode & 07777) == 0700;
}

bool owner_only_file(const struct stat& status) noexcept {
    return S_ISREG(status.st_mode) && status.st_uid == ::geteuid() &&
           (status.st_mode & 07777) == 0600;
}

int open_directory_tree_nofollow(const std::filesystem::path& path) {
    int current = ::open(path.root_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (current < 0) return -1;
    for (const auto& component : path.relative_path()) {
        if (component.empty() || component == ".") continue;
        const int next = ::openat(current, component.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        const int saved_error = errno;
        ::close(current);
        if (next < 0) { errno = saved_error; return -1; }
        current = next;
    }
    return current;
}
#endif

std::string to_hex(const unsigned char* bytes, std::size_t size) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result(size * 2, '0');
    for (std::size_t i = 0; i < size; ++i) {
        result[2 * i] = digits[bytes[i] >> 4U];
        result[2 * i + 1] = digits[bytes[i] & 0x0fU];
    }
    return result;
}

bool valid_storage_ids(const TransferId& transfer, const FileId& file) {
    return transfer::valid_identifier(transfer) && transfer::valid_identifier(file);
}

bool storage_path_has_redirect(const std::filesystem::path& path) {
    auto current = path.root_path();
    for (const auto& component : path.relative_path()) {
        current /= component;
#ifdef _WIN32
        const DWORD attributes = GetFileAttributesW(current.c_str());
        if (attributes != INVALID_FILE_ATTRIBUTES && (attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0) return true;
#else
        std::error_code ec;
        const auto status = std::filesystem::symlink_status(current, ec);
        if (!ec && std::filesystem::is_symlink(status)) return true;
#endif
    }
    return false;
}

std::string checkpoint_name(const TransferId& transfer, const FileId& file, const char* suffix) {
    return transfer + "_" + file + suffix;
}

bool parse_checkpoint_name(std::string_view name, TransferId& transfer, FileId& file) {
    constexpr std::size_t kNameSize = 36 + 1 + 36 + 5;
    if (name.size() != kNameSize || name[36] != '_' || name.substr(73) != ".ckpt") return false;
    transfer.assign(name.substr(0, 36));
    file.assign(name.substr(37, 36));
    return valid_storage_ids(transfer, file);
}

bool parse_staging_name(std::string_view name, FileId& file) {
    if (name.size() != 41 || name.substr(36) != ".part") return false;
    file.assign(name.substr(0, 36));
    return transfer::valid_identifier(file);
}

#ifdef _WIN32
struct PrivateDirectorySecurity {
    std::vector<std::byte> token_buffer;
    PSID system_sid{nullptr};
    PACL acl{nullptr};
    SECURITY_DESCRIPTOR descriptor{};
    SECURITY_ATTRIBUTES attributes{};

    ~PrivateDirectorySecurity() {
        if (acl != nullptr) LocalFree(acl);
        if (system_sid != nullptr) FreeSid(system_sid);
    }

    common::EngineError initialize() {
        HANDLE token = INVALID_HANDLE_VALUE;
        if (!OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &token))
            return storage_error(native_error("OpenProcessToken", GetLastError()));
        DWORD required = 0;
        (void)GetTokenInformation(token, TokenUser, nullptr, 0, &required);
        if (required == 0) {
            const auto error = GetLastError();
            CloseHandle(token);
            return storage_error(native_error("GetTokenInformation(TokenUser size)", error));
        }
        try {
            token_buffer.resize(required);
        } catch (const std::bad_alloc&) {
            CloseHandle(token);
            return storage_error("unable to allocate process-token SID buffer");
        }
        if (!GetTokenInformation(token, TokenUser, token_buffer.data(), required, &required)) {
            const auto error = GetLastError();
            CloseHandle(token);
            return storage_error(native_error("GetTokenInformation(TokenUser)", error));
        }
        CloseHandle(token);

        const auto* token_user = reinterpret_cast<const TOKEN_USER*>(token_buffer.data());
        SID_IDENTIFIER_AUTHORITY authority = SECURITY_NT_AUTHORITY;
        if (!AllocateAndInitializeSid(&authority, 1, SECURITY_LOCAL_SYSTEM_RID, 0, 0, 0, 0, 0, 0, 0, &system_sid))
            return storage_error(native_error("AllocateAndInitializeSid(SYSTEM)", GetLastError()));

        EXPLICIT_ACCESSW entries[2]{};
        for (auto& entry : entries) {
            entry.grfAccessPermissions = FILE_ALL_ACCESS;
            entry.grfAccessMode = SET_ACCESS;
            entry.grfInheritance = SUB_CONTAINERS_AND_OBJECTS_INHERIT;
            entry.Trustee.TrusteeForm = TRUSTEE_IS_SID;
        }
        entries[0].Trustee.TrusteeType = TRUSTEE_IS_USER;
        entries[0].Trustee.ptstrName = static_cast<LPWSTR>(token_user->User.Sid);
        entries[1].Trustee.TrusteeType = TRUSTEE_IS_WELL_KNOWN_GROUP;
        entries[1].Trustee.ptstrName = static_cast<LPWSTR>(system_sid);

        const DWORD acl_error = SetEntriesInAclW(2, entries, nullptr, &acl);
        if (acl_error != ERROR_SUCCESS) return storage_error(native_error("SetEntriesInAclW", acl_error));
        if (!InitializeSecurityDescriptor(&descriptor, SECURITY_DESCRIPTOR_REVISION))
            return storage_error(native_error("InitializeSecurityDescriptor", GetLastError()));
        if (!SetSecurityDescriptorDacl(&descriptor, TRUE, acl, FALSE))
            return storage_error(native_error("SetSecurityDescriptorDacl", GetLastError()));
        if (!SetSecurityDescriptorControl(&descriptor, SE_DACL_PROTECTED, SE_DACL_PROTECTED))
            return storage_error(native_error("SetSecurityDescriptorControl(SE_DACL_PROTECTED)", GetLastError()));

        attributes.nLength = sizeof(attributes);
        attributes.lpSecurityDescriptor = &descriptor;
        attributes.bInheritHandle = FALSE;
        return {};
    }

    common::EngineError apply(const HANDLE directory, const char* scope) const {
        const DWORD set_error = SetSecurityInfo(
            directory, SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            nullptr, nullptr, acl, nullptr);
        if (set_error != ERROR_SUCCESS) {
            const auto action = std::string{"SetSecurityInfo("} + scope + ")";
            return storage_error(native_error(action.c_str(), set_error));
        }
        return {};
    }
};

bool has_exact_private_lock_acl(const HANDLE file) {
    PSID owner = nullptr;
    PACL dacl = nullptr;
    PSECURITY_DESCRIPTOR descriptor = nullptr;
    const DWORD security_status = GetSecurityInfo(file, SE_FILE_OBJECT,
        OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION, &owner, nullptr, &dacl, nullptr, &descriptor);
    if (security_status != ERROR_SUCCESS || descriptor == nullptr || dacl == nullptr || dacl->AceCount != 2) {
        if (descriptor != nullptr) LocalFree(descriptor);
        return false;
    }
    HANDLE token = INVALID_HANDLE_VALUE;
    DWORD required = 0;
    bool valid = false;
    std::vector<std::byte> token_data;
    PSID system_sid = nullptr;
    SID_IDENTIFIER_AUTHORITY authority = SECURITY_NT_AUTHORITY;
    if (OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &token)) {
        (void)GetTokenInformation(token, TokenUser, nullptr, 0, &required);
        try { token_data.resize(required); } catch (const std::bad_alloc&) { required = 0; }
        if (required > 0 && GetTokenInformation(token, TokenUser, token_data.data(), required, &required) &&
            AllocateAndInitializeSid(&authority, 1, SECURITY_LOCAL_SYSTEM_RID, 0, 0, 0, 0, 0, 0, 0, &system_sid)) {
            const auto* token_user = reinterpret_cast<const TOKEN_USER*>(token_data.data());
            SECURITY_DESCRIPTOR_CONTROL control{};
            DWORD revision = 0;
            bool current_user_allowed = false;
            bool system_allowed = false;
            for (DWORD index = 0; index < dacl->AceCount; ++index) {
                void* raw = nullptr;
                if (!GetAce(dacl, index, &raw) || raw == nullptr) continue;
                const auto* header = static_cast<const ACE_HEADER*>(raw);
                if (header->AceType != ACCESS_ALLOWED_ACE_TYPE) continue;
                const auto* ace = static_cast<const ACCESS_ALLOWED_ACE*>(raw);
                auto* sid = const_cast<DWORD*>(&ace->SidStart);
                const bool full_access = (ace->Mask & FILE_ALL_ACCESS) == FILE_ALL_ACCESS;
                if (full_access && EqualSid(token_user->User.Sid, sid)) current_user_allowed = true;
                if (full_access && EqualSid(system_sid, sid)) system_allowed = true;
            }
            valid = owner != nullptr && EqualSid(owner, token_user->User.Sid) &&
                GetSecurityDescriptorControl(descriptor, &control, &revision) &&
                (control & SE_DACL_PROTECTED) != 0 && current_user_allowed && system_allowed;
        }
    }
    if (system_sid != nullptr) FreeSid(system_sid);
    if (token != INVALID_HANDLE_VALUE) CloseHandle(token);
    LocalFree(descriptor);
    return valid;
}
#endif

} // namespace

common::EngineError sha256_bytes(const std::span<const std::byte> data, std::string& digest) {
    std::array<unsigned char, EVP_MAX_MD_SIZE> output{};
    unsigned int output_size = 0;
    if (EVP_Digest(data.data(), data.size(), output.data(), &output_size, EVP_sha256(), nullptr) != 1 || output_size != 32) {
        return storage_error("SHA-256 calculation failed");
    }
    digest = to_hex(output.data(), output_size);
    return {};
}

struct LocalStorage::Impl {
    explicit Impl(std::filesystem::path root_path) : root(std::move(root_path)) {}

    struct FileRecord {
#ifdef _WIN32
        HANDLE directory{INVALID_HANDLE_VALUE};
        HANDLE file{INVALID_HANDLE_VALUE};
#else
        int directory{-1};
        int file{-1};
#endif
        std::uint64_t size{};
    };

    ~Impl() {
        for (auto& [key, entry] : files) {
            (void)key;
#ifdef _WIN32
            if (entry.file != INVALID_HANDLE_VALUE) CloseHandle(entry.file);
            if (entry.directory != INVALID_HANDLE_VALUE) CloseHandle(entry.directory);
#else
            if (entry.file >= 0) ::close(entry.file);
            if (entry.directory >= 0) ::close(entry.directory);
#endif
        }
#ifdef _WIN32
        if (stage_directory != INVALID_HANDLE_VALUE) CloseHandle(stage_directory);
        if (checkpoint_directory != INVALID_HANDLE_VALUE) CloseHandle(checkpoint_directory);
        if (ownership_lock != INVALID_HANDLE_VALUE) {
            (void)UnlockFileEx(ownership_lock, 0, 1, 0, &ownership_overlapped);
            CloseHandle(ownership_lock);
        }
        if (ownership_root != INVALID_HANDLE_VALUE) CloseHandle(ownership_root);
#else
        if (stage_directory >= 0) ::close(stage_directory);
        if (checkpoint_directory >= 0) ::close(checkpoint_directory);
        if (root_fd >= 0) ::close(root_fd);
        if (ownership_lock >= 0) {
            (void)::flock(ownership_lock, LOCK_UN);
            ::close(ownership_lock);
        }
#endif
    }

    std::string key(const TransferId& transfer, const FileId& file) const {
        return transfer + ":" + file;
    }

    common::EngineError ensure_stage_directory() {
        if (stage_ready) return {};
        std::error_code ec;
        root = std::filesystem::absolute(root, ec).lexically_normal();
        if (ec) return storage_error("cannot resolve storage root: " + ec.message());
#ifdef _WIN32
        if (root == root.root_path())
            return storage_error("storage root must be a dedicated directory, not a volume or share root");
#endif
        auto root_status = std::filesystem::symlink_status(root, ec);
        if (!ec && std::filesystem::is_symlink(root_status))
            return storage_error("storage root must not be a symlink or reparse point");
        if (ec && ec != std::errc::no_such_file_or_directory)
            return storage_error("cannot inspect storage root: " + ec.message());
        ec.clear();
#ifdef _WIN32
        if (!root.parent_path().empty()) {
            std::filesystem::create_directories(root.parent_path(), ec);
            if (ec) return storage_error("cannot create storage root parent: " + ec.message());
        }
        PrivateDirectorySecurity private_security;
        auto security_error = private_security.initialize();
        if (!security_error.ok()) return security_error;
        const bool root_created = CreateDirectoryW(root.c_str(), &private_security.attributes) != FALSE;
        const DWORD root_create_error = root_created ? ERROR_SUCCESS : GetLastError();
        if (!root_created && root_create_error != ERROR_ALREADY_EXISTS)
            return storage_error(native_error("CreateDirectoryW(storage root)", root_create_error));
#else
        if (!root.parent_path().empty()) {
            std::filesystem::create_directories(root.parent_path(), ec);
            if (ec) return storage_error("cannot create storage root parent: " + ec.message());
        }
        if (::mkdir(root.c_str(), 0700) != 0 && errno != EEXIST)
            return storage_error(native_error("mkdir(storage root)", static_cast<unsigned long>(errno)));
#endif
        root_status = std::filesystem::symlink_status(root, ec);
        if (ec || std::filesystem::is_symlink(root_status))
            return storage_error("storage root must be a real directory, not a symlink");
        const auto stage_path = root / "staging";
#ifdef _WIN32
        HANDLE root_handle = CreateFileW(root.c_str(), FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | READ_CONTROL | WRITE_DAC,
                                         FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
                                         FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (root_handle == INVALID_HANDLE_VALUE)
            return storage_error(native_error("open storage root", GetLastError()));
        FILE_ATTRIBUTE_TAG_INFO root_tag{};
        const bool safe_root = GetFileInformationByHandleEx(root_handle, FileAttributeTagInfo, &root_tag, sizeof(root_tag)) &&
            (root_tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0 &&
            (root_tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) == 0;
        const auto root_acl_error = !safe_root ?
            storage_error("storage root must be a real directory, not a reparse point") :
            (root_created ? common::EngineError{} : private_security.apply(root_handle, "storage root"));
        CloseHandle(root_handle);
        if (!safe_root) return storage_error("storage root must be a real directory, not a reparse point");
        if (!root_acl_error.ok()) return root_acl_error;
        const bool stage_created = CreateDirectoryW(stage_path.c_str(), &private_security.attributes) != FALSE;
        const DWORD stage_create_error = stage_created ? ERROR_SUCCESS : GetLastError();
        if (!stage_created && stage_create_error != ERROR_ALREADY_EXISTS)
            return storage_error(native_error("CreateDirectoryW(staging)", stage_create_error));
        stage_directory = CreateFileW(stage_path.c_str(), FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | READ_CONTROL | WRITE_DAC,
                                      FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
                                      FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (stage_directory == INVALID_HANDLE_VALUE)
            return storage_error(native_error("open staging directory", GetLastError()));
        FILE_ATTRIBUTE_TAG_INFO tag{};
        if (!GetFileInformationByHandleEx(stage_directory, FileAttributeTagInfo, &tag, sizeof(tag)) ||
            (tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0 ||
            (tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
            CloseHandle(stage_directory); stage_directory = INVALID_HANDLE_VALUE;
            return storage_error("staging root must be a real directory, not a reparse point");
        }
        const auto stage_acl_error = stage_created ? common::EngineError{} :
            private_security.apply(stage_directory, "staging directory");
        if (!stage_acl_error.ok()) {
            CloseHandle(stage_directory); stage_directory = INVALID_HANDLE_VALUE;
            return stage_acl_error;
        }
        const auto checkpoint_path = root / "checkpoints";
        const bool checkpoint_created = CreateDirectoryW(checkpoint_path.c_str(), &private_security.attributes) != FALSE;
        const DWORD checkpoint_create_error = checkpoint_created ? ERROR_SUCCESS : GetLastError();
        if (!checkpoint_created && checkpoint_create_error != ERROR_ALREADY_EXISTS)
            return storage_error(native_error("CreateDirectoryW(checkpoints)", checkpoint_create_error));
        checkpoint_directory = CreateFileW(checkpoint_path.c_str(),
            FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | READ_CONTROL | WRITE_DAC,
            FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (checkpoint_directory == INVALID_HANDLE_VALUE)
            return storage_error(native_error("open checkpoint directory", GetLastError()));
        FILE_ATTRIBUTE_TAG_INFO checkpoint_tag{};
        if (!GetFileInformationByHandleEx(checkpoint_directory, FileAttributeTagInfo,
                &checkpoint_tag, sizeof(checkpoint_tag)) ||
            (checkpoint_tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0 ||
            (checkpoint_tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
            CloseHandle(checkpoint_directory); checkpoint_directory = INVALID_HANDLE_VALUE;
            return storage_error("checkpoint root must be a real directory, not a reparse point");
        }
        if (!checkpoint_created) {
            const auto checkpoint_acl_error = private_security.apply(checkpoint_directory, "checkpoint directory");
            if (!checkpoint_acl_error.ok()) {
                CloseHandle(checkpoint_directory); checkpoint_directory = INVALID_HANDLE_VALUE;
                return checkpoint_acl_error;
            }
        }
#else
        const int root_handle = root_directory();
        if (root_handle < 0) return storage_error(native_error("open storage root", static_cast<unsigned long>(errno)));
        struct stat root_status{};
        if (::fstat(root_handle, &root_status) != 0 || !owner_only_directory(root_status))
            return storage_error("storage root has unsafe type, owner, or permissions; expected an owner-only directory");
        if (::mkdirat(root_handle, "staging", 0700) != 0 && errno != EEXIST)
            return storage_error(native_error("mkdirat(staging)", static_cast<unsigned long>(errno)));
        stage_directory = ::openat(root_handle, "staging", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (stage_directory < 0) return storage_error(native_error("openat(staging)", static_cast<unsigned long>(errno)));
        struct stat status{};
        if (::fstat(stage_directory, &status) != 0 || !owner_only_directory(status)) {
            ::close(stage_directory); stage_directory = -1;
            return storage_error("staging root has unsafe type, owner, or permissions");
        }
        if (::mkdirat(root_handle, "checkpoints", 0700) != 0 && errno != EEXIST)
            return storage_error(native_error("mkdirat(checkpoints)", static_cast<unsigned long>(errno)));
        checkpoint_directory = ::openat(root_handle, "checkpoints", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (checkpoint_directory < 0)
            return storage_error(native_error("openat(checkpoints)", static_cast<unsigned long>(errno)));
        struct stat checkpoint_status{};
        if (::fstat(checkpoint_directory, &checkpoint_status) != 0 || !owner_only_directory(checkpoint_status)) {
            ::close(checkpoint_directory); checkpoint_directory = -1;
            return storage_error("checkpoint root has unsafe type, owner, or permissions");
        }
#endif
        stage_ready = true;
        return {};
    }

#ifndef _WIN32
    int root_directory() {
        if (root_fd >= 0) return root_fd;
        root_fd = ::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        return root_fd;
    }
#endif

    std::filesystem::path root;
    bool stage_ready{false};
#ifdef _WIN32
    HANDLE stage_directory{INVALID_HANDLE_VALUE};
    HANDLE checkpoint_directory{INVALID_HANDLE_VALUE};
    HANDLE ownership_lock{INVALID_HANDLE_VALUE};
    HANDLE ownership_root{INVALID_HANDLE_VALUE};
    OVERLAPPED ownership_overlapped{};
#else
    int root_fd{-1};
    int stage_directory{-1};
    int checkpoint_directory{-1};
    int ownership_lock{-1};
#endif
    std::mutex mutex;
    std::unordered_map<std::string, FileRecord> files;
};

LocalStorage::LocalStorage(std::filesystem::path root) : impl_(std::make_unique<Impl>(std::move(root))) {}
LocalStorage::~LocalStorage() = default;

common::EngineError LocalStorage::acquire_exclusive_root_lock() {
    auto& impl = *impl_;
    std::lock_guard guard{impl.mutex};
    if (impl.stage_ready || !impl.files.empty())
        return storage_error("storage-root ownership must be acquired before storage access");
#ifdef _WIN32
    if (impl.ownership_lock != INVALID_HANDLE_VALUE)
        return storage_error("storage root lock is already held by this engine");
#else
    if (impl.ownership_lock >= 0) return storage_error("storage root lock is already held by this engine");
#endif
    std::error_code ec;
    impl.root = std::filesystem::absolute(impl.root, ec).lexically_normal();
    if (ec) return storage_error("cannot resolve storage root: " + ec.message());
    if (storage_path_has_redirect(impl.root)) return storage_error("storage root path contains a symlink or reparse-point component");
    auto root_status = std::filesystem::symlink_status(impl.root, ec);
    if (!ec && std::filesystem::is_symlink(root_status)) return storage_error("storage root must not be a symlink or reparse point");
    if (ec == std::errc::no_such_file_or_directory) {
        ec.clear();
        if (!impl.root.parent_path().empty()) std::filesystem::create_directories(impl.root.parent_path(), ec);
        if (ec) return storage_error("cannot create storage root parent: " + ec.message());
#ifdef _WIN32
        PrivateDirectorySecurity security;
        auto security_error = security.initialize();
        if (!security_error.ok()) return security_error;
        if (!CreateDirectoryW(impl.root.c_str(), &security.attributes) && GetLastError() != ERROR_ALREADY_EXISTS)
            return storage_error(native_error("CreateDirectoryW(storage root)", GetLastError()));
#else
        if (::mkdir(impl.root.c_str(), 0700) != 0 && errno != EEXIST)
            return storage_error(native_error("mkdir(storage root)", static_cast<unsigned long>(errno)));
#endif
    } else if (ec) return storage_error("cannot inspect storage root: " + ec.message());
    if (storage_path_has_redirect(impl.root)) return storage_error("storage root path contains a symlink or reparse-point component");
    impl.root = std::filesystem::canonical(impl.root, ec);
    if (ec) return storage_error("cannot canonicalize storage root: " + ec.message());
#ifdef _WIN32
    if (impl.root == impl.root.root_path()) return storage_error("storage root must be a dedicated directory");
    PrivateDirectorySecurity security;
    auto security_error = security.initialize();
    if (!security_error.ok()) return security_error;
    HANDLE root = CreateFileW(impl.root.c_str(), FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | READ_CONTROL | WRITE_DAC,
        FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (root == INVALID_HANDLE_VALUE) return storage_error(native_error("open storage root for ownership", GetLastError()));
    FILE_ATTRIBUTE_TAG_INFO root_tag{};
    const bool safe_root = GetFileInformationByHandleEx(root, FileAttributeTagInfo, &root_tag, sizeof(root_tag)) &&
        (root_tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0 &&
        (root_tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) == 0;
    security_error = safe_root ? security.apply(root, "storage root") : storage_error("storage root is not a safe directory");
    if (!security_error.ok()) { CloseHandle(root); return security_error; }
    impl.ownership_root = root;
    const auto lock_path = impl.root / L".relay-engine.lock";
    impl.ownership_lock = CreateFileW(lock_path.c_str(), GENERIC_READ | GENERIC_WRITE | READ_CONTROL | WRITE_DAC,
        FILE_SHARE_READ | FILE_SHARE_WRITE, &security.attributes, OPEN_ALWAYS,
        FILE_ATTRIBUTE_HIDDEN | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (impl.ownership_lock == INVALID_HANDLE_VALUE) {
        const auto code = GetLastError();
        CloseHandle(impl.ownership_root); impl.ownership_root = INVALID_HANDLE_VALUE;
        return storage_error(native_error("open storage-root lock file", code));
    }
    FILE_ATTRIBUTE_TAG_INFO lock_tag{};
    BY_HANDLE_FILE_INFORMATION lock_info{};
    if (!GetFileInformationByHandleEx(impl.ownership_lock, FileAttributeTagInfo, &lock_tag, sizeof(lock_tag)) ||
        (lock_tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0 ||
        (lock_tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 ||
        GetFileType(impl.ownership_lock) != FILE_TYPE_DISK ||
        !GetFileInformationByHandle(impl.ownership_lock, &lock_info) || lock_info.nNumberOfLinks != 1) {
        CloseHandle(impl.ownership_lock); impl.ownership_lock = INVALID_HANDLE_VALUE;
        CloseHandle(impl.ownership_root); impl.ownership_root = INVALID_HANDLE_VALUE;
        return storage_error("storage-root lock must be a regular non-reparse file");
    }
    if (!has_exact_private_lock_acl(impl.ownership_lock)) {
        CloseHandle(impl.ownership_lock); impl.ownership_lock = INVALID_HANDLE_VALUE;
        CloseHandle(impl.ownership_root); impl.ownership_root = INVALID_HANDLE_VALUE;
        return storage_error("storage-root lock has an unexpected owner or ACL");
    }
    security_error = security.apply(impl.ownership_lock, "storage-root lock file");
    if (!security_error.ok()) { CloseHandle(impl.ownership_lock); impl.ownership_lock = INVALID_HANDLE_VALUE;
        CloseHandle(impl.ownership_root); impl.ownership_root = INVALID_HANDLE_VALUE; return security_error; }
    if (!LockFileEx(impl.ownership_lock, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY, 0,
                    1, 0, &impl.ownership_overlapped)) {
        const auto code = GetLastError(); CloseHandle(impl.ownership_lock); impl.ownership_lock = INVALID_HANDLE_VALUE;
        CloseHandle(impl.ownership_root); impl.ownership_root = INVALID_HANDLE_VALUE;
        return storage_error(native_error("LockFileEx(storage root)", code));
    }
#else
    impl.root_fd = open_directory_tree_nofollow(impl.root);
    if (impl.root_fd < 0) return storage_error(native_error("open storage root", static_cast<unsigned long>(errno)));
    struct stat root_stat{};
    if (::fstat(impl.root_fd, &root_stat) != 0 || !owner_only_directory(root_stat))
        return storage_error("storage root has unsafe owner, type, or permissions");
    impl.ownership_lock = ::openat(impl.root_fd, ".relay-engine.lock", O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (impl.ownership_lock < 0) return storage_error(native_error("openat(storage-root lock)", static_cast<unsigned long>(errno)));
    struct stat lock_stat{};
    if (::fstat(impl.ownership_lock, &lock_stat) != 0 || !owner_only_file(lock_stat) || lock_stat.st_nlink != 1) {
        ::close(impl.ownership_lock); impl.ownership_lock = -1;
        return storage_error("storage-root lock must be an owner-only regular file with one link");
    }
    if (::flock(impl.ownership_lock, LOCK_EX | LOCK_NB) != 0) {
        const auto code = errno; ::close(impl.ownership_lock); impl.ownership_lock = -1;
        return storage_error(native_error("flock(storage root)", static_cast<unsigned long>(code)));
    }
#endif
    return {};
}

std::filesystem::path LocalStorage::staging_path(const TransferId& transfer_id, const FileId& file_id) const {
    if (!valid_storage_ids(transfer_id, file_id)) return {};
    return impl_->root / "staging" / transfer_id / (file_id + ".part");
}

std::filesystem::path LocalStorage::checkpoint_path(const TransferId& transfer_id, const FileId& file_id) const {
    if (!valid_storage_ids(transfer_id, file_id)) return {};
    return impl_->root / "checkpoints" / checkpoint_name(transfer_id, file_id, ".ckpt");
}

common::EngineError LocalStorage::create_staging_file(
    const TransferId& transfer_id, const FileId& file_id, const std::uint64_t expected_size) {
    if (!valid_storage_ids(transfer_id, file_id) || expected_size == 0 ||
        expected_size > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())
#ifndef _WIN32
        || expected_size > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())
#endif
    )
        return {common::ErrorCode::InvalidArgument, "invalid staging file identifiers or size"};

    std::lock_guard lock{impl_->mutex};
    auto ready = impl_->ensure_stage_directory();
    if (!ready.ok()) return ready;
    const auto file_key = impl_->key(transfer_id, file_id);
    if (const auto existing = impl_->files.find(file_key); existing != impl_->files.end()) {
        if (existing->second.size != expected_size) return {common::ErrorCode::Conflict, "staging file already exists with a different size"};
        return {};
    }

    Impl::FileRecord record;
    record.size = expected_size;
    const auto file_name = file_id + ".part";
#ifdef _WIN32
    const auto transfer_path = impl_->root / "staging" / transfer_id;
    bool transfer_directory_created = false;
#endif
    auto discard_record = [&]() noexcept {
#ifdef _WIN32
        if (record.file != INVALID_HANDLE_VALUE) {
            FILE_DISPOSITION_INFO disposition{}; disposition.DeleteFile = TRUE;
            (void)SetFileInformationByHandle(record.file, FileDispositionInfo, &disposition, sizeof(disposition));
            (void)CloseHandle(record.file); record.file = INVALID_HANDLE_VALUE;
        }
        if (record.directory != INVALID_HANDLE_VALUE) {
            (void)CloseHandle(record.directory); record.directory = INVALID_HANDLE_VALUE;
        }
        if (transfer_directory_created) (void)RemoveDirectoryW(transfer_path.c_str());
#else
        if (record.file >= 0) {
            (void)::unlinkat(record.directory, file_name.c_str(), 0);
            (void)::close(record.file); record.file = -1;
        }
        if (record.directory >= 0) { (void)::close(record.directory); record.directory = -1; }
#endif
    };
#ifdef _WIN32
    PrivateDirectorySecurity private_security;
    auto security_error = private_security.initialize();
    if (!security_error.ok()) return security_error;
    transfer_directory_created = CreateDirectoryW(transfer_path.c_str(), &private_security.attributes) != FALSE;
    const DWORD transfer_create_error = transfer_directory_created ? ERROR_SUCCESS : GetLastError();
    if (!transfer_directory_created && transfer_create_error != ERROR_ALREADY_EXISTS)
        return storage_error(native_error("CreateDirectoryW(transfer)", transfer_create_error));
    record.directory = CreateFileW(transfer_path.c_str(), FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | READ_CONTROL | WRITE_DAC,
                                   FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
                                   FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (record.directory == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError(); discard_record();
        return storage_error(native_error("open transfer directory", error));
    }
    FILE_ATTRIBUTE_TAG_INFO directory_tag{};
    if (!GetFileInformationByHandleEx(record.directory, FileAttributeTagInfo, &directory_tag, sizeof(directory_tag)) ||
        (directory_tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0 ||
        (directory_tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
        discard_record(); return storage_error("transfer directory is not a safe directory");
    }
    const auto transfer_acl_error = transfer_directory_created ? common::EngineError{} :
        private_security.apply(record.directory, "transfer directory");
    if (!transfer_acl_error.ok()) { discard_record(); return transfer_acl_error; }
    const auto file_path = transfer_path / file_name;
    record.file = CreateFileW(file_path.c_str(), GENERIC_READ | GENERIC_WRITE | DELETE,
                              0, nullptr,
                              CREATE_NEW, FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (record.file == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError(); discard_record(); return storage_error(native_error("open staging file", error));
    }
    FILE_ATTRIBUTE_TAG_INFO file_tag{};
    BY_HANDLE_FILE_INFORMATION file_info{};
    if (!GetFileInformationByHandleEx(record.file, FileAttributeTagInfo, &file_tag, sizeof(file_tag)) ||
        (file_tag.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0 ||
        !GetFileInformationByHandle(record.file, &file_info) || file_info.nNumberOfLinks != 1) {
        discard_record();
        return storage_error("staging file must be a regular file without reparse points or hard links");
    }
    LARGE_INTEGER position{}; position.QuadPart = static_cast<LONGLONG>(expected_size);
    if (!SetFilePointerEx(record.file, position, nullptr, FILE_BEGIN) || !SetEndOfFile(record.file)) {
        const auto error = GetLastError(); discard_record();
        return storage_error(native_error("size staging file", error));
    }
#else
    if (::mkdirat(impl_->stage_directory, transfer_id.c_str(), 0700) != 0 && errno != EEXIST)
        return storage_error(native_error("mkdirat(transfer)", static_cast<unsigned long>(errno)));
    record.directory = ::openat(impl_->stage_directory, transfer_id.c_str(),
                                 O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (record.directory < 0) return storage_error(native_error("openat(transfer)", static_cast<unsigned long>(errno)));
    struct stat directory_status{};
    if (::fstat(record.directory, &directory_status) != 0 || !owner_only_directory(directory_status)) {
        ::close(record.directory); return storage_error("transfer directory has unsafe type, owner, or permissions");
    }
    record.file = ::openat(record.directory, file_name.c_str(),
                           O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
    if (record.file < 0) { const auto error = errno; ::close(record.directory); return storage_error(native_error("openat(staging file)", static_cast<unsigned long>(error))); }
    struct stat file_status{};
    if (::fstat(record.file, &file_status) != 0 || !owner_only_file(file_status) || file_status.st_nlink != 1) {
        discard_record(); return storage_error("staging file must be owner-only, engine-owned, regular, and without hard links");
    }
    if (::ftruncate(record.file, static_cast<off_t>(expected_size)) != 0) {
        const auto error = errno; discard_record(); return storage_error(native_error("ftruncate(staging file)", static_cast<unsigned long>(error)));
    }
#endif
    try {
        impl_->files.emplace(file_key, record);
    } catch (...) {
        discard_record();
        return storage_error("unable to allocate staging file handle record");
    }
    return {};
}

common::EngineError LocalStorage::open_staging_file(
    const TransferId& transfer_id, const FileId& file_id, const std::uint64_t expected_size,
    const bool allow_empty_created_resize) {
    if (!valid_storage_ids(transfer_id, file_id) || expected_size == 0 ||
        expected_size > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()))
        return {common::ErrorCode::InvalidArgument, "invalid recovered staging file identifiers or size"};
    std::lock_guard lock{impl_->mutex};
    const auto ready = impl_->ensure_stage_directory();
    if (!ready.ok()) return ready;
    const auto file_key = impl_->key(transfer_id, file_id);
    if (impl_->files.contains(file_key))
        return {common::ErrorCode::Conflict, "staging file is already open"};
    Impl::FileRecord record;
    record.size = expected_size;
#ifdef _WIN32
    const auto transfer_path = impl_->root / "staging" / transfer_id;
    record.directory = CreateFileW(transfer_path.c_str(),
        FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY | READ_CONTROL | WRITE_DAC,
        FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (record.directory == INVALID_HANDLE_VALUE)
        return storage_error(native_error("open recovered transfer directory", GetLastError()));
    FILE_ATTRIBUTE_TAG_INFO dir_tag{};
    if (!GetFileInformationByHandleEx(record.directory, FileAttributeTagInfo, &dir_tag, sizeof(dir_tag)) ||
        (dir_tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0 ||
        (dir_tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
        CloseHandle(record.directory);
        return storage_error("recovered transfer directory is unsafe");
    }
    PrivateDirectorySecurity security;
    const auto security_error = security.initialize();
    if (!security_error.ok()) { CloseHandle(record.directory); return security_error; }
    const auto acl_error = security.apply(record.directory, "recovered transfer directory");
    if (!acl_error.ok()) { CloseHandle(record.directory); return acl_error; }
    const auto file_path = transfer_path / (file_id + ".part");
    record.file = CreateFileW(file_path.c_str(), GENERIC_READ | GENERIC_WRITE | DELETE,
        0, nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (record.file == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError(); CloseHandle(record.directory);
        return storage_error(native_error("open recovered staging file", error));
    }
    FILE_ATTRIBUTE_TAG_INFO file_tag{};
    BY_HANDLE_FILE_INFORMATION file_info{};
    LARGE_INTEGER actual_size{};
    if (!GetFileInformationByHandleEx(record.file, FileAttributeTagInfo, &file_tag, sizeof(file_tag)) ||
        (file_tag.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0 ||
        !GetFileInformationByHandle(record.file, &file_info) || file_info.nNumberOfLinks != 1 ||
        !GetFileSizeEx(record.file, &actual_size) || actual_size.QuadPart < 0) {
        CloseHandle(record.file); CloseHandle(record.directory);
        return storage_error("recovered staging file type, link count, or size is inconsistent");
    }
    if (static_cast<std::uint64_t>(actual_size.QuadPart) != expected_size) {
        if (!allow_empty_created_resize) {
            CloseHandle(record.file); CloseHandle(record.directory);
            return storage_error("recovered staging file type, link count, or size is inconsistent");
        }
        LARGE_INTEGER position{}; position.QuadPart = static_cast<LONGLONG>(expected_size);
        if (!SetFilePointerEx(record.file, position, nullptr, FILE_BEGIN) || !SetEndOfFile(record.file) ||
            !FlushFileBuffers(record.file)) {
            const auto error = GetLastError(); CloseHandle(record.file); CloseHandle(record.directory);
            return storage_error(native_error("repair empty CREATED staging file", error));
        }
    }
#else
    record.directory = ::openat(impl_->stage_directory, transfer_id.c_str(),
        O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (record.directory < 0)
        return storage_error(native_error("openat(recovered transfer directory)", static_cast<unsigned long>(errno)));
    struct stat directory_status{};
    if (::fstat(record.directory, &directory_status) != 0 || !owner_only_directory(directory_status)) {
        ::close(record.directory);
        return storage_error("recovered transfer directory has unsafe type, owner, or permissions");
    }
    record.file = ::openat(record.directory, (file_id + ".part").c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (record.file < 0) { const auto error = errno; ::close(record.directory); return storage_error(native_error("openat(recovered staging file)", static_cast<unsigned long>(error))); }
    struct stat file_status{};
    if (::fstat(record.file, &file_status) != 0 || !owner_only_file(file_status) ||
        file_status.st_nlink != 1 || file_status.st_size < 0) {
        ::close(record.file); ::close(record.directory);
        return storage_error("recovered staging file type, link count, or size is inconsistent");
    }
    if (static_cast<std::uint64_t>(file_status.st_size) != expected_size) {
        if (!allow_empty_created_resize || ::ftruncate(record.file, static_cast<off_t>(expected_size)) != 0 ||
            ::fsync(record.file) != 0) {
            const auto error = errno; ::close(record.file); ::close(record.directory);
            return storage_error(native_error("repair empty CREATED staging file", static_cast<unsigned long>(error)));
        }
    }
#endif
    try {
        impl_->files.emplace(file_key, record);
    } catch (const std::bad_alloc&) {
#ifdef _WIN32
        CloseHandle(record.file); CloseHandle(record.directory);
#else
        ::close(record.file); ::close(record.directory);
#endif
        return storage_error("unable to allocate recovered staging file record");
    }
    return {};
}

common::EngineError LocalStorage::write_checkpoint(
    const TransferId& transfer_id, const FileId& file_id, const std::span<const std::byte> bytes) {
    constexpr std::size_t kAbsoluteCheckpointLimit = 64U * 1024U * 1024U;
    if (!valid_storage_ids(transfer_id, file_id) || bytes.empty() || bytes.size() > kAbsoluteCheckpointLimit)
        return {common::ErrorCode::InvalidArgument, "invalid checkpoint identifiers or size"};
    std::lock_guard lock{impl_->mutex};
    const auto ready = impl_->ensure_stage_directory();
    if (!ready.ok()) return ready;
    const auto final_name = checkpoint_name(transfer_id, file_id, ".ckpt");
    const auto temp_name = checkpoint_name(transfer_id, file_id, ".tmp");
#ifdef _WIN32
    const auto checkpoint_dir = impl_->root / "checkpoints";
    const auto temp_path = checkpoint_dir / temp_name;
    const auto final_path = checkpoint_dir / final_name;
    HANDLE file = CreateFileW(temp_path.c_str(), GENERIC_WRITE, 0, nullptr, CREATE_ALWAYS,
        FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (file == INVALID_HANDLE_VALUE) return storage_error(native_error("create checkpoint temporary", GetLastError()));
    FILE_ATTRIBUTE_TAG_INFO tag{};
    BY_HANDLE_FILE_INFORMATION info{};
    if (!GetFileInformationByHandleEx(file, FileAttributeTagInfo, &tag, sizeof(tag)) ||
        (tag.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0 ||
        !GetFileInformationByHandle(file, &info) || info.nNumberOfLinks != 1) {
        CloseHandle(file);
        return storage_error("checkpoint temporary is not a private regular file");
    }
    std::size_t written = 0;
    while (written < bytes.size()) {
        const DWORD amount = static_cast<DWORD>(std::min<std::size_t>(bytes.size() - written, MAXDWORD));
        DWORD result = 0;
        if (!WriteFile(file, bytes.data() + written, amount, &result, nullptr) || result == 0) {
            const auto error = GetLastError(); CloseHandle(file); DeleteFileW(temp_path.c_str());
            return storage_error(native_error("write checkpoint temporary", error));
        }
        written += result;
    }
    if (!FlushFileBuffers(file)) {
        const auto error = GetLastError(); CloseHandle(file); DeleteFileW(temp_path.c_str());
        return storage_error(native_error("FlushFileBuffers(checkpoint)", error));
    }
    if (!CloseHandle(file)) {
        const auto error = GetLastError(); DeleteFileW(temp_path.c_str());
        return storage_error(native_error("close checkpoint temporary", error));
    }
    if (!MoveFileExW(temp_path.c_str(), final_path.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
        const auto error = GetLastError(); DeleteFileW(temp_path.c_str());
        return storage_error(native_error("atomic checkpoint replacement", error));
    }
#else
    int file = ::openat(impl_->checkpoint_directory, temp_name.c_str(),
        O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (file < 0 && errno == EEXIST)
        file = ::openat(impl_->checkpoint_directory, temp_name.c_str(), O_WRONLY | O_CLOEXEC | O_NOFOLLOW);
    if (file < 0) return storage_error(native_error("openat(checkpoint temporary)", static_cast<unsigned long>(errno)));
    struct stat status{};
    if (::fstat(file, &status) != 0) {
        const auto error = errno; ::close(file);
        return storage_error(native_error("fstat(checkpoint temporary)", static_cast<unsigned long>(error)));
    }
    if (!owner_only_file(status) || status.st_nlink != 1) {
        ::close(file);
        return storage_error("checkpoint temporary has unsafe type, owner, permissions, or link count");
    }
    if (::ftruncate(file, 0) != 0) {
        const auto error = errno; ::close(file);
        return storage_error(native_error("ftruncate(checkpoint temporary)", static_cast<unsigned long>(error)));
    }
    std::size_t written = 0;
    while (written < bytes.size()) {
        const auto result = ::write(file, bytes.data() + written, bytes.size() - written);
        if (result < 0) { if (errno == EINTR) continue; const auto error = errno; ::close(file); ::unlinkat(impl_->checkpoint_directory, temp_name.c_str(), 0); return storage_error(native_error("write checkpoint temporary", static_cast<unsigned long>(error))); }
        if (result == 0) { ::close(file); ::unlinkat(impl_->checkpoint_directory, temp_name.c_str(), 0); return storage_error("checkpoint write made no progress"); }
        written += static_cast<std::size_t>(result);
    }
    while (::fsync(file) != 0) {
        if (errno == EINTR) continue;
        const auto error = errno; ::close(file); ::unlinkat(impl_->checkpoint_directory, temp_name.c_str(), 0);
        return storage_error(native_error("fsync(checkpoint)", static_cast<unsigned long>(error)));
    }
    if (::close(file) != 0) {
        const auto error = errno; ::unlinkat(impl_->checkpoint_directory, temp_name.c_str(), 0);
        return storage_error(native_error("close checkpoint temporary", static_cast<unsigned long>(error)));
    }
    if (::renameat(impl_->checkpoint_directory, temp_name.c_str(), impl_->checkpoint_directory, final_name.c_str()) != 0) {
        const auto error = errno; ::unlinkat(impl_->checkpoint_directory, temp_name.c_str(), 0);
        return storage_error(native_error("renameat(checkpoint)", static_cast<unsigned long>(error)));
    }
    while (::fsync(impl_->checkpoint_directory) != 0) {
        if (errno == EINTR) continue;
        return storage_error(native_error("fsync(checkpoint directory)", static_cast<unsigned long>(errno)));
    }
#endif
    return {};
}

common::EngineError LocalStorage::list_checkpoints(
    const std::size_t max_count, std::vector<CheckpointRef>& checkpoints) {
    std::lock_guard lock{impl_->mutex};
    const auto ready = impl_->ensure_stage_directory();
    if (!ready.ok()) return ready;
    checkpoints.clear();
#ifdef _WIN32
    const auto pattern = (impl_->root / "checkpoints" / L"*").wstring();
    WIN32_FIND_DATAW data{};
    HANDLE find = FindFirstFileW(pattern.c_str(), &data);
    if (find == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND) return {};
        return storage_error(native_error("FindFirstFileW(checkpoints)", error));
    }
    common::EngineError result;
    do {
        const std::wstring_view wide_name{data.cFileName};
        if (wide_name == L"." || wide_name == L"..") continue;
        std::string name;
        name.reserve(wide_name.size());
        for (const wchar_t c : wide_name) {
            if (c > 0x7f) { result = storage_error("checkpoint directory contains an invalid filename"); break; }
            name.push_back(static_cast<char>(c));
        }
        if (!result.ok()) break;
        if (name.ends_with(".tmp")) continue;
        CheckpointRef ref;
        if (!parse_checkpoint_name(name, ref.transfer_id, ref.file_id)) {
            result = storage_error("checkpoint directory contains an invalid checkpoint filename"); break;
        }
        if ((data.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0) {
            result = storage_error("checkpoint entry is not a regular file"); break;
        }
        if (checkpoints.size() >= max_count) {
            result = {common::ErrorCode::ResourceExhausted, "persisted checkpoint count exceeds the configured limit"}; break;
        }
        checkpoints.push_back(std::move(ref));
    } while (FindNextFileW(find, &data));
    const DWORD iteration_error = GetLastError();
    FindClose(find);
    if (result.ok() && iteration_error != ERROR_NO_MORE_FILES)
        return storage_error(native_error("FindNextFileW(checkpoints)", iteration_error));
    return result;
#else
    const int duplicate = ::openat(impl_->checkpoint_directory, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (duplicate < 0) return storage_error(native_error("openat(checkpoint directory)", static_cast<unsigned long>(errno)));
    DIR* directory = ::fdopendir(duplicate);
    if (directory == nullptr) { const auto error = errno; ::close(duplicate); return storage_error(native_error("fdopendir(checkpoints)", static_cast<unsigned long>(error))); }
    common::EngineError result;
    errno = 0;
    while (const auto* entry = ::readdir(directory)) {
        const std::string_view name{entry->d_name};
        if (name == "." || name == ".." || name.ends_with(".tmp")) continue;
        CheckpointRef ref;
        if (!parse_checkpoint_name(name, ref.transfer_id, ref.file_id)) {
            result = storage_error("checkpoint directory contains an invalid checkpoint filename"); break;
        }
        if (checkpoints.size() >= max_count) {
            result = {common::ErrorCode::ResourceExhausted, "persisted checkpoint count exceeds the configured limit"}; break;
        }
        checkpoints.push_back(std::move(ref));
        errno = 0;
    }
    const int iteration_error = errno;
    ::closedir(directory);
    if (result.ok() && iteration_error != 0)
        return storage_error(native_error("readdir(checkpoints)", static_cast<unsigned long>(iteration_error)));
    return result;
#endif
}

common::EngineError LocalStorage::list_staging_files(
    const std::size_t max_count, std::vector<CheckpointRef>& files) {
    std::lock_guard lock{impl_->mutex};
    const auto ready = impl_->ensure_stage_directory();
    if (!ready.ok()) return ready;
    files.clear();
#ifdef _WIN32
    const auto pattern = (impl_->root / "staging" / L"*").wstring();
    WIN32_FIND_DATAW directory_data{};
    HANDLE directories = FindFirstFileW(pattern.c_str(), &directory_data);
    if (directories == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND) return {};
        return storage_error(native_error("FindFirstFileW(staging)", error));
    }
    common::EngineError result;
    do {
        std::wstring_view transfer_wide{directory_data.cFileName};
        if (transfer_wide == L"." || transfer_wide == L"..") continue;
        std::string transfer_id;
        for (const wchar_t c : transfer_wide) {
            if (c > 0x7f) { result = storage_error("staging contains an invalid transfer directory name"); break; }
            transfer_id.push_back(static_cast<char>(c));
        }
        if (!result.ok()) break;
        if (!transfer::valid_identifier(transfer_id) ||
            (directory_data.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0 ||
            (directory_data.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0) {
            result = storage_error("staging contains an unsafe transfer directory"); break;
        }
        const auto file_pattern = (impl_->root / "staging" / transfer_id / L"*").wstring();
        WIN32_FIND_DATAW file_data{};
        HANDLE entries = FindFirstFileW(file_pattern.c_str(), &file_data);
        if (entries == INVALID_HANDLE_VALUE) {
            const auto error = GetLastError();
            if (error == ERROR_FILE_NOT_FOUND) continue;
            result = storage_error(native_error("FindFirstFileW(staging files)", error)); break;
        }
        do {
            std::wstring_view file_wide{file_data.cFileName};
            if (file_wide == L"." || file_wide == L"..") continue;
            std::string file_name;
            for (const wchar_t c : file_wide) {
                if (c > 0x7f) { result = storage_error("staging contains an invalid file name"); break; }
                file_name.push_back(static_cast<char>(c));
            }
            FileId file_id;
            if (!result.ok()) break;
            if (!parse_staging_name(file_name, file_id) ||
                (file_data.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0) {
                result = storage_error("staging contains an unsafe or unexpected file"); break;
            }
            if (files.size() >= max_count) {
                result = {common::ErrorCode::ResourceExhausted, "staging file count exceeds the configured limit"}; break;
            }
            files.push_back({transfer_id, std::move(file_id)});
        } while (FindNextFileW(entries, &file_data));
        const DWORD file_error = GetLastError();
        FindClose(entries);
        if (result.ok() && file_error != ERROR_NO_MORE_FILES) {
            result = storage_error(native_error("FindNextFileW(staging files)", file_error)); break;
        }
    } while (FindNextFileW(directories, &directory_data));
    const DWORD directory_error = GetLastError();
    FindClose(directories);
    if (result.ok() && directory_error != ERROR_NO_MORE_FILES)
        return storage_error(native_error("FindNextFileW(staging)", directory_error));
    return result;
#else
    const int duplicate = ::openat(impl_->stage_directory, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (duplicate < 0) return storage_error(native_error("openat(staging directory)", static_cast<unsigned long>(errno)));
    DIR* directories = ::fdopendir(duplicate);
    if (directories == nullptr) { const auto error = errno; ::close(duplicate); return storage_error(native_error("fdopendir(staging)", static_cast<unsigned long>(error))); }
    common::EngineError result;
    errno = 0;
    while (const auto* directory_entry = ::readdir(directories)) {
        const std::string_view transfer_id{directory_entry->d_name};
        if (transfer_id == "." || transfer_id == "..") continue;
        if (!transfer::valid_identifier(transfer_id)) { result = storage_error("staging contains an invalid transfer directory name"); break; }
        const int transfer_dir = ::openat(impl_->stage_directory, std::string{transfer_id}.c_str(),
            O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (transfer_dir < 0) { result = storage_error(native_error("openat(staging transfer directory)", static_cast<unsigned long>(errno))); break; }
        struct stat dir_status{};
        if (::fstat(transfer_dir, &dir_status) != 0 || !owner_only_directory(dir_status)) {
            ::close(transfer_dir); result = storage_error("staging transfer directory is unsafe"); break;
        }
        const int file_dup = ::openat(transfer_dir, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (file_dup < 0) { const auto error = errno; ::close(transfer_dir); result = storage_error(native_error("openat(transfer directory)", static_cast<unsigned long>(error))); break; }
        DIR* entries = ::fdopendir(file_dup);
        if (entries == nullptr) { const auto error = errno; ::close(file_dup); ::close(transfer_dir); result = storage_error(native_error("fdopendir(transfer)", static_cast<unsigned long>(error))); break; }
        errno = 0;
        while (const auto* file_entry = ::readdir(entries)) {
            const std::string_view name{file_entry->d_name};
            if (name == "." || name == "..") continue;
            FileId file_id;
            if (!parse_staging_name(name, file_id)) { result = storage_error("staging contains an unsafe or unexpected file"); break; }
            struct stat file_status{};
            if (::fstatat(transfer_dir, std::string{name}.c_str(), &file_status, AT_SYMLINK_NOFOLLOW) != 0 ||
                !owner_only_file(file_status) || file_status.st_nlink != 1) {
                result = storage_error("staging file is not a safe regular file"); break;
            }
            if (files.size() >= max_count) { result = {common::ErrorCode::ResourceExhausted, "staging file count exceeds the configured limit"}; break; }
            files.push_back({std::string{transfer_id}, std::move(file_id)});
            errno = 0;
        }
        const int entry_error = errno;
        ::closedir(entries); ::close(transfer_dir);
        if (result.ok() && entry_error != 0) { result = storage_error(native_error("readdir(staging transfer)", static_cast<unsigned long>(entry_error))); break; }
        if (!result.ok()) break;
        errno = 0;
    }
    const int directory_error = errno;
    ::closedir(directories);
    if (result.ok() && directory_error != 0) return storage_error(native_error("readdir(staging)", static_cast<unsigned long>(directory_error)));
    return result;
#endif
}

common::EngineError LocalStorage::read_checkpoint(
    const TransferId& transfer_id, const FileId& file_id, const std::size_t max_bytes,
    std::vector<std::byte>& bytes) {
    if (!valid_storage_ids(transfer_id, file_id) || max_bytes == 0 || max_bytes > 64U * 1024U * 1024U)
        return {common::ErrorCode::InvalidArgument, "invalid checkpoint read identifiers or limit"};
    std::lock_guard lock{impl_->mutex};
    const auto ready = impl_->ensure_stage_directory();
    if (!ready.ok()) return ready;
    const auto name = checkpoint_name(transfer_id, file_id, ".ckpt");
    bytes.clear();
#ifdef _WIN32
    const auto path = impl_->root / "checkpoints" / name;
    HANDLE file = CreateFileW(path.c_str(), GENERIC_READ | FILE_READ_ATTRIBUTES, FILE_SHARE_READ,
        nullptr, OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (file == INVALID_HANDLE_VALUE) return storage_error(native_error("open checkpoint", GetLastError()));
    FILE_ATTRIBUTE_TAG_INFO tag{};
    BY_HANDLE_FILE_INFORMATION info{};
    LARGE_INTEGER size{};
    if (!GetFileInformationByHandleEx(file, FileAttributeTagInfo, &tag, sizeof(tag)) ||
        (tag.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0 ||
        !GetFileInformationByHandle(file, &info) || info.nNumberOfLinks != 1 ||
        !GetFileSizeEx(file, &size) || size.QuadPart <= 0 || static_cast<std::uint64_t>(size.QuadPart) > max_bytes) {
        CloseHandle(file); return storage_error("checkpoint file type, link count, or size is invalid");
    }
    try { bytes.resize(static_cast<std::size_t>(size.QuadPart)); }
    catch (const std::bad_alloc&) { CloseHandle(file); return storage_error("unable to allocate bounded checkpoint buffer"); }
    std::size_t received = 0;
    while (received < bytes.size()) {
        const DWORD amount = static_cast<DWORD>(std::min<std::size_t>(bytes.size() - received, MAXDWORD));
        DWORD result = 0;
        if (!ReadFile(file, bytes.data() + received, amount, &result, nullptr) || result == 0) {
            const auto error = GetLastError(); CloseHandle(file); bytes.clear();
            return storage_error(native_error("read checkpoint", error));
        }
        received += result;
    }
    CloseHandle(file);
#else
    const int file = ::openat(impl_->checkpoint_directory, name.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (file < 0) return storage_error(native_error("openat(checkpoint)", static_cast<unsigned long>(errno)));
    struct stat status{};
    if (::fstat(file, &status) != 0 || !owner_only_file(status) || status.st_nlink != 1 ||
        status.st_size <= 0 || static_cast<std::uint64_t>(status.st_size) > max_bytes) {
        ::close(file); return storage_error("checkpoint file type, link count, or size is invalid");
    }
    try { bytes.resize(static_cast<std::size_t>(status.st_size)); }
    catch (const std::bad_alloc&) { ::close(file); return storage_error("unable to allocate bounded checkpoint buffer"); }
    std::size_t received = 0;
    while (received < bytes.size()) {
        const auto result = ::read(file, bytes.data() + received, bytes.size() - received);
        if (result < 0) { if (errno == EINTR) continue; const auto error = errno; ::close(file); bytes.clear(); return storage_error(native_error("read(checkpoint)", static_cast<unsigned long>(error))); }
        if (result == 0) { ::close(file); bytes.clear(); return storage_error("checkpoint file became truncated while reading"); }
        received += static_cast<std::size_t>(result);
    }
    ::close(file);
#endif
    return {};
}

common::EngineError LocalStorage::remove_checkpoint(
    const TransferId& transfer_id, const FileId& file_id) {
    if (!valid_storage_ids(transfer_id, file_id))
        return {common::ErrorCode::InvalidArgument, "invalid checkpoint identifiers"};
    std::lock_guard lock{impl_->mutex};
    const auto ready = impl_->ensure_stage_directory();
    if (!ready.ok()) return ready;
    const auto name = checkpoint_name(transfer_id, file_id, ".ckpt");
#ifdef _WIN32
    const auto path = impl_->root / "checkpoints" / name;
    HANDLE file = CreateFileW(path.c_str(), DELETE | FILE_READ_ATTRIBUTES, FILE_SHARE_READ,
        nullptr, OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
    if (file == INVALID_HANDLE_VALUE) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) return {};
        return storage_error(native_error("open checkpoint for deletion", error));
    }
    FILE_ATTRIBUTE_TAG_INFO tag{};
    if (!GetFileInformationByHandleEx(file, FileAttributeTagInfo, &tag, sizeof(tag)) ||
        (tag.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0) {
        CloseHandle(file); return storage_error("refusing to delete an unsafe checkpoint entry");
    }
    FILE_DISPOSITION_INFO disposition{}; disposition.DeleteFile = TRUE;
    if (!SetFileInformationByHandle(file, FileDispositionInfo, &disposition, sizeof(disposition))) {
        const auto error = GetLastError(); CloseHandle(file);
        return storage_error(native_error("mark checkpoint for deletion", error));
    }
    if (!CloseHandle(file)) return storage_error(native_error("close deleted checkpoint", GetLastError()));
#else
    struct stat status{};
    if (::fstatat(impl_->checkpoint_directory, name.c_str(), &status, AT_SYMLINK_NOFOLLOW) != 0) {
        if (errno == ENOENT) return {};
        return storage_error(native_error("fstatat(checkpoint for deletion)", static_cast<unsigned long>(errno)));
    }
    if (!owner_only_file(status) || status.st_nlink != 1)
        return storage_error("refusing to remove checkpoint with unsafe owner, permissions, type, or link count");
    if (::unlinkat(impl_->checkpoint_directory, name.c_str(), 0) != 0 && errno != ENOENT)
        return storage_error(native_error("unlinkat(checkpoint)", static_cast<unsigned long>(errno)));
    while (::fsync(impl_->checkpoint_directory) != 0) {
        if (errno == EINTR) continue;
        return storage_error(native_error("fsync(checkpoint directory)", static_cast<unsigned long>(errno)));
    }
#endif
    return {};
}

common::EngineError LocalStorage::write_at(
    const TransferId& transfer_id, const FileId& file_id, const std::uint64_t offset,
    const std::span<const std::byte> data) {
    std::lock_guard lock{impl_->mutex};
    const auto found = impl_->files.find(impl_->key(transfer_id, file_id));
    if (found == impl_->files.end()) return {common::ErrorCode::InvalidState, "staging file is not open"};
    const auto size = found->second.size;
    if (offset > size || data.size() > size - offset) return {common::ErrorCode::InvalidArgument, "positioned write exceeds staging file size"};
    std::size_t written = 0;
    while (written < data.size()) {
#ifdef _WIN32
        LARGE_INTEGER position{}; position.QuadPart = static_cast<LONGLONG>(offset + written);
        if (!SetFilePointerEx(found->second.file, position, nullptr, FILE_BEGIN))
            return storage_error(native_error("SetFilePointerEx(write)", GetLastError()));
        const DWORD amount = static_cast<DWORD>(std::min<std::size_t>(data.size() - written, MAXDWORD));
        DWORD result = 0;
        if (!WriteFile(found->second.file, data.data() + written, amount, &result, nullptr))
            return storage_error(native_error("WriteFile", GetLastError()));
#else
        const auto amount = std::min<std::size_t>(data.size() - written, static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
        const auto result = ::pwrite(found->second.file, data.data() + written, amount,
                                     static_cast<off_t>(offset + written));
        if (result < 0) { if (errno == EINTR) continue; return storage_error(native_error("pwrite", static_cast<unsigned long>(errno))); }
#endif
        if (result == 0) return storage_error("positioned write made no progress");
        written += static_cast<std::size_t>(result);
    }
    return {};
}

common::EngineError LocalStorage::sync_file(const TransferId& transfer_id, const FileId& file_id) {
    std::lock_guard lock{impl_->mutex};
    const auto found = impl_->files.find(impl_->key(transfer_id, file_id));
    if (found == impl_->files.end()) return {common::ErrorCode::InvalidState, "staging file is not open"};
#ifdef _WIN32
    if (!FlushFileBuffers(found->second.file)) return storage_error(native_error("FlushFileBuffers", GetLastError()));
#else
    while (::fsync(found->second.file) != 0) {
        if (errno == EINTR) continue;
        return storage_error(native_error("fsync", static_cast<unsigned long>(errno)));
    }
#endif
    return {};
}

common::EngineError LocalStorage::read_at(
    const TransferId& transfer_id, const FileId& file_id, const std::uint64_t offset,
    const std::span<std::byte> data) {
    std::lock_guard lock{impl_->mutex};
    const auto found = impl_->files.find(impl_->key(transfer_id, file_id));
    if (found == impl_->files.end()) return {common::ErrorCode::InvalidState, "staging file is not open"};
    if (offset > found->second.size || data.size() > found->second.size - offset)
        return {common::ErrorCode::InvalidArgument, "positioned read exceeds staging file size"};
    std::size_t received = 0;
    while (received < data.size()) {
#ifdef _WIN32
        LARGE_INTEGER position{}; position.QuadPart = static_cast<LONGLONG>(offset + received);
        if (!SetFilePointerEx(found->second.file, position, nullptr, FILE_BEGIN))
            return storage_error(native_error("SetFilePointerEx(read)", GetLastError()));
        const DWORD amount = static_cast<DWORD>(std::min<std::size_t>(data.size() - received, MAXDWORD));
        DWORD result = 0;
        if (!ReadFile(found->second.file, data.data() + received, amount, &result, nullptr))
            return storage_error(native_error("ReadFile", GetLastError()));
#else
        const auto amount = std::min<std::size_t>(data.size() - received, static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
        const auto result = ::pread(found->second.file, data.data() + received, amount,
                                    static_cast<off_t>(offset + received));
        if (result < 0) { if (errno == EINTR) continue; return storage_error(native_error("pread", static_cast<unsigned long>(errno))); }
#endif
        if (result == 0) return storage_error("positioned read made no progress");
        received += static_cast<std::size_t>(result);
    }
    return {};
}

common::EngineError LocalStorage::remove_staging_file(
    const TransferId& transfer_id, const FileId& file_id) {
    if (!valid_storage_ids(transfer_id, file_id))
        return {common::ErrorCode::InvalidArgument, "invalid staging file identifiers"};
    std::lock_guard lock{impl_->mutex};
    const auto file_key = impl_->key(transfer_id, file_id);
    const auto found = impl_->files.find(file_key);
    if (found == impl_->files.end()) {
        const auto ready = impl_->ensure_stage_directory();
        if (!ready.ok()) return ready;
#ifdef _WIN32
        const auto transfer_path = impl_->root / "staging" / transfer_id;
        HANDLE file = CreateFileW((transfer_path / (file_id + ".part")).c_str(), DELETE | FILE_READ_ATTRIBUTES,
            FILE_SHARE_READ, nullptr, OPEN_EXISTING, FILE_FLAG_OPEN_REPARSE_POINT, nullptr);
        if (file == INVALID_HANDLE_VALUE) {
            const auto error = GetLastError();
            if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) return {};
            return storage_error(native_error("open staging file for idempotent deletion", error));
        }
        FILE_ATTRIBUTE_TAG_INFO tag{};
        if (!GetFileInformationByHandleEx(file, FileAttributeTagInfo, &tag, sizeof(tag)) ||
            (tag.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) != 0) {
            CloseHandle(file); return storage_error("refusing to remove an unsafe staging entry");
        }
        FILE_DISPOSITION_INFO disposition{}; disposition.DeleteFile = TRUE;
        if (!SetFileInformationByHandle(file, FileDispositionInfo, &disposition, sizeof(disposition))) {
            const auto error = GetLastError(); CloseHandle(file);
            return storage_error(native_error("mark staging file for deletion", error));
        }
        if (!CloseHandle(file)) return storage_error(native_error("close deleted staging file", GetLastError()));
#else
        const int directory = ::openat(impl_->stage_directory, transfer_id.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (directory < 0) {
            if (errno == ENOENT) return {};
            return storage_error(native_error("openat(staging directory for deletion)", static_cast<unsigned long>(errno)));
        }
        struct stat directory_status{};
        if (::fstat(directory, &directory_status) != 0 || !owner_only_directory(directory_status)) {
            ::close(directory);
            return storage_error("staging directory for deletion has unsafe owner or permissions");
        }
        const auto name = file_id + ".part";
        struct stat file_status{};
        if (::fstatat(directory, name.c_str(), &file_status, AT_SYMLINK_NOFOLLOW) != 0) {
            const auto error = errno;
            ::close(directory);
            if (error == ENOENT) return {};
            return storage_error(native_error("fstatat(staging file for deletion)", static_cast<unsigned long>(error)));
        }
        if (!owner_only_file(file_status) || file_status.st_nlink != 1) {
            ::close(directory);
            return storage_error("refusing to remove staging file with unsafe owner, permissions, type, or link count");
        }
        if (::unlinkat(directory, name.c_str(), 0) != 0 && errno != ENOENT) {
            const auto error = errno; ::close(directory);
            return storage_error(native_error("unlinkat(staging file)", static_cast<unsigned long>(error)));
        }
        while (::fsync(directory) != 0) {
            if (errno == EINTR) continue;
            const auto error = errno; ::close(directory);
            return storage_error(native_error("fsync(staging directory)", static_cast<unsigned long>(error)));
        }
        ::close(directory);
#endif
        return {};
    }
#ifdef _WIN32
    if (found->second.file != INVALID_HANDLE_VALUE) {
        FILE_DISPOSITION_INFO disposition{};
        disposition.DeleteFile = TRUE;
        if (!SetFileInformationByHandle(found->second.file, FileDispositionInfo, &disposition, sizeof(disposition)))
            return storage_error(native_error("mark staging file for deletion", GetLastError()));
        if (!CloseHandle(found->second.file))
            return storage_error(native_error("close deleted staging file", GetLastError()));
        found->second.file = INVALID_HANDLE_VALUE;
    }
    if (found->second.directory != INVALID_HANDLE_VALUE) {
        if (!CloseHandle(found->second.directory))
            return storage_error(native_error("close staging directory", GetLastError()));
        found->second.directory = INVALID_HANDLE_VALUE;
    }
#else
    const auto file_name = file_id + ".part";
    struct stat directory_status{};
    struct stat file_status{};
    if (::fstat(found->second.directory, &directory_status) != 0 || !owner_only_directory(directory_status) ||
        ::fstat(found->second.file, &file_status) != 0 || !owner_only_file(file_status) || file_status.st_nlink != 1)
        return storage_error("staging file or directory has unsafe owner, permissions, type, or link count");
    if (::unlinkat(found->second.directory, file_name.c_str(), 0) != 0 && errno != ENOENT)
        return storage_error(native_error("unlinkat(staging file)", static_cast<unsigned long>(errno)));
    while (::fsync(found->second.directory) != 0) {
        if (errno == EINTR) continue;
        return storage_error(native_error("fsync(staging directory)", static_cast<unsigned long>(errno)));
    }
    if (::close(found->second.file) != 0)
        return storage_error(native_error("close removed staging file", static_cast<unsigned long>(errno)));
    found->second.file = -1;
    if (::close(found->second.directory) != 0)
        return storage_error(native_error("close staging directory", static_cast<unsigned long>(errno)));
    found->second.directory = -1;
#endif
    impl_->files.erase(found);
    return {};
}

common::EngineError LocalStorage::sha256_file(
    const TransferId& transfer_id, const FileId& file_id, std::string& digest) {
    std::lock_guard lock{impl_->mutex};
    const auto found = impl_->files.find(impl_->key(transfer_id, file_id));
    if (found == impl_->files.end()) return {common::ErrorCode::InvalidState, "staging file is not open"};
    EVP_MD_CTX* context = EVP_MD_CTX_new();
    if (context == nullptr) return storage_error("unable to allocate SHA-256 context");
    const bool initialized = EVP_DigestInit_ex(context, EVP_sha256(), nullptr) == 1;
    if (!initialized) { EVP_MD_CTX_free(context); return storage_error("unable to initialize SHA-256"); }
    std::array<std::byte, 64U * 1024U> buffer{};
    std::uint64_t offset = 0;
    while (offset < found->second.size) {
        const auto amount = static_cast<std::size_t>(std::min<std::uint64_t>(buffer.size(), found->second.size - offset));
#ifdef _WIN32
        LARGE_INTEGER position{}; position.QuadPart = static_cast<LONGLONG>(offset);
        if (!SetFilePointerEx(found->second.file, position, nullptr, FILE_BEGIN)) {
            const auto error = GetLastError(); EVP_MD_CTX_free(context); return storage_error(native_error("SetFilePointerEx(hash)", error));
        }
        DWORD read = 0;
        if (!ReadFile(found->second.file, buffer.data(), static_cast<DWORD>(amount), &read, nullptr) || read == 0) {
            const auto error = GetLastError(); EVP_MD_CTX_free(context); return storage_error(native_error("ReadFile(hash)", error));
        }
        const auto read_count = static_cast<std::size_t>(read);
#else
        const auto result = ::pread(found->second.file, buffer.data(), amount, static_cast<off_t>(offset));
        if (result < 0) { if (errno == EINTR) continue; const auto error = errno; EVP_MD_CTX_free(context); return storage_error(native_error("pread(hash)", static_cast<unsigned long>(error))); }
        if (result == 0) { EVP_MD_CTX_free(context); return storage_error("unexpected end of staging file during SHA-256"); }
        const auto read_count = static_cast<std::size_t>(result);
#endif
        if (EVP_DigestUpdate(context, buffer.data(), read_count) != 1) {
            EVP_MD_CTX_free(context); return storage_error("SHA-256 update failed");
        }
        offset += read_count;
    }
    std::array<unsigned char, EVP_MAX_MD_SIZE> output{};
    unsigned int output_size = 0;
    const bool finalized = EVP_DigestFinal_ex(context, output.data(), &output_size) == 1 && output_size == 32;
    EVP_MD_CTX_free(context);
    if (!finalized) return storage_error("SHA-256 finalization failed");
    digest = to_hex(output.data(), output_size);
    return {};
}

} // namespace relay::storage
