#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <mutex>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/pal/fs_types.hpp>

#if defined(_WIN32)
#  include <muxio/pal/win32/fs.hpp>
#elif defined(__unix__) || defined(__APPLE__)
#  include <muxio/pal/posix/fs.hpp>
#else
#  error "Muxio has no filesystem PAL for this platform"
#endif

namespace muxio::pal {

/// Owning native file handle shared by the async file façade and its
/// cancellation-safe blocking fallback.
class FileState {
public:
    explicit FileState(NativeFile native) noexcept : handle{native} {}
    FileState(const FileState&) = delete;
    FileState& operator=(const FileState&) = delete;

    ~FileState() { close(); }

    [[nodiscard]] auto native() const noexcept -> NativeFile {
        return handle.load(std::memory_order_acquire);
    }

    void close() noexcept {
        const NativeFile native =
            handle.exchange(invalid_file, std::memory_order_acq_rel);
        if (native != invalid_file) {
            close_file(native);
        }
    }

    std::atomic<NativeFile> handle{invalid_file};
    /// Serializes the blocking fallback; a cancelled waiter may release its
    /// caller buffer while the worker still owns a copy.
    std::mutex io_mutex{};
    /// Guards one-time IOCP association on Windows.
    std::mutex setup_mutex{};
    std::atomic<bool> associated{false};
};

namespace detail {

[[nodiscard]] inline auto native_path(std::string_view path)
    -> std::filesystem::path {
    if (path.empty()) {
        return {};
    }
    return std::filesystem::path{std::u8string{
        reinterpret_cast<const char8_t*>(path.data()), path.size()}};
}

} // namespace detail

[[nodiscard]] inline auto path_metadata(std::string_view path)
    -> expected<FileMetadata, error_code> {
    std::error_code error;
    const std::filesystem::path native = detail::native_path(path);
    const auto link_status = std::filesystem::symlink_status(native, error);
    if (error) {
        return fail(error);
    }
    FileMetadata result{};
    result.is_symlink = std::filesystem::is_symlink(link_status);
    const auto status =
        result.is_symlink ? std::filesystem::status(native, error) : link_status;
    if (error) {
        return fail(error);
    }
    result.is_file = std::filesystem::is_regular_file(status);
    result.is_directory = std::filesystem::is_directory(status);
    if (result.is_file) {
        result.size = std::filesystem::file_size(native, error);
        if (error) {
            return fail(error);
        }
    }
    return result;
}

[[nodiscard]] inline auto create_directory(std::string_view path)
    -> status<error_code> {
    std::error_code error;
    std::filesystem::create_directory(detail::native_path(path), error);
    return error ? status<error_code>{fail(error)} : status<error_code>{};
}

[[nodiscard]] inline auto create_directories(std::string_view path)
    -> status<error_code> {
    std::error_code error;
    std::filesystem::create_directories(detail::native_path(path), error);
    return error ? status<error_code>{fail(error)} : status<error_code>{};
}

[[nodiscard]] inline auto remove_file(std::string_view path) -> status<error_code> {
    std::error_code error;
    std::filesystem::remove(detail::native_path(path), error);
    return error ? status<error_code>{fail(error)} : status<error_code>{};
}

[[nodiscard]] inline auto remove_all(std::string_view path) -> status<error_code> {
    std::error_code error;
    std::filesystem::remove_all(detail::native_path(path), error);
    return error ? status<error_code>{fail(error)} : status<error_code>{};
}

[[nodiscard]] inline auto rename_file(std::string_view from, std::string_view to)
    -> status<error_code> {
    std::error_code error;
    std::filesystem::rename(detail::native_path(from), detail::native_path(to),
                            error);
    return error ? status<error_code>{fail(error)} : status<error_code>{};
}

[[nodiscard]] inline auto copy_file(std::string_view from, std::string_view to)
    -> status<error_code> {
    std::error_code error;
    std::filesystem::copy_file(detail::native_path(from), detail::native_path(to),
                               std::filesystem::copy_options::overwrite_existing,
                               error);
    return error ? status<error_code>{fail(error)} : status<error_code>{};
}

} // namespace muxio::pal
