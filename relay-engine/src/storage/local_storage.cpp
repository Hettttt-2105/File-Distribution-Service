#include "relay/storage/local_storage.hpp"

#include "relay/transfer/protocol.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <limits>
#include <mutex>
#include <new>
#include <string>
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
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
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
#else
        if (stage_directory >= 0) ::close(stage_directory);
        if (root_fd >= 0) ::close(root_fd);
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
        std::filesystem::create_directories(root, ec);
        if (ec) return storage_error("cannot create storage root: " + ec.message());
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
#else
        const int root_handle = root_directory();
        if (root_handle < 0) return storage_error(native_error("open storage root", static_cast<unsigned long>(errno)));
        if (::mkdirat(root_handle, "staging", 0700) != 0 && errno != EEXIST)
            return storage_error(native_error("mkdirat(staging)", static_cast<unsigned long>(errno)));
        stage_directory = ::openat(root_handle, "staging", O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (stage_directory < 0) return storage_error(native_error("openat(staging)", static_cast<unsigned long>(errno)));
        struct stat status{};
        if (::fstat(stage_directory, &status) != 0 || !S_ISDIR(status.st_mode) ||
            status.st_uid != ::geteuid() || (status.st_mode & 0022) != 0) {
            ::close(stage_directory); stage_directory = -1;
            return storage_error("staging root has unsafe type, owner, or permissions");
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
#else
    int root_fd{-1};
    int stage_directory{-1};
#endif
    std::mutex mutex;
    std::unordered_map<std::string, FileRecord> files;
};

LocalStorage::LocalStorage(std::filesystem::path root) : impl_(std::make_unique<Impl>(std::move(root))) {}
LocalStorage::~LocalStorage() = default;

std::filesystem::path LocalStorage::staging_path(const TransferId& transfer_id, const FileId& file_id) const {
    if (!valid_storage_ids(transfer_id, file_id)) return {};
    return impl_->root / "staging" / transfer_id / (file_id + ".part");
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
    if (::fstat(record.directory, &directory_status) != 0 || !S_ISDIR(directory_status.st_mode) ||
        directory_status.st_uid != ::geteuid() || (directory_status.st_mode & 0022) != 0) {
        ::close(record.directory); return storage_error("transfer directory has unsafe type, owner, or permissions");
    }
    record.file = ::openat(record.directory, file_name.c_str(),
                           O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
    if (record.file < 0) { const auto error = errno; ::close(record.directory); return storage_error(native_error("openat(staging file)", static_cast<unsigned long>(error))); }
    struct stat file_status{};
    if (::fstat(record.file, &file_status) != 0 || !S_ISREG(file_status.st_mode) || file_status.st_nlink != 1) {
        discard_record(); return storage_error("staging file must be a regular file without hard links");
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
    if (found == impl_->files.end())
        return {common::ErrorCode::InvalidState, "staging file is not owned by this storage instance"};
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
