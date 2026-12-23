#pragma once

// Windows-only PAL. Keep the body inert when an editor parses this header on
// another platform.
#if defined(_WIN32)

#ifndef WIN32_LEAN_AND_MEAN
#  define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#  define NOMINMAX
#endif
#if !defined(_WIN32_WINNT)
#  define _WIN32_WINNT 0x0601
#endif

#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <winsock2.h>
#include <windows.h>

#include <muxio/core/error.hpp>
#include <muxio/pal/fs_types.hpp>

namespace muxio::pal {

using NativeFile = HANDLE;
// `INVALID_HANDLE_VALUE` is a pointer cast, which MSVC does not accept in a
// constant expression, so this stays a runtime-initialized inline constant.
inline const NativeFile invalid_file = INVALID_HANDLE_VALUE;

[[nodiscard]] inline auto win32_error(DWORD code) noexcept -> error_code {
    return error_code{static_cast<int>(code), std::system_category()};
}

namespace detail {

[[nodiscard]] inline auto utf8_to_wide(std::string_view text) noexcept -> std::wstring {
    if (text.empty()) {
        return {};
    }
    const int length = ::MultiByteToWideChar(
        CP_UTF8, MB_ERR_INVALID_CHARS, text.data(), static_cast<int>(text.size()),
        nullptr, 0);
    if (length > 0) {
        std::wstring result(static_cast<std::size_t>(length), L'\0');
        (void)::MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.data(),
                                    static_cast<int>(text.size()), result.data(),
                                    length);
        return result;
    }
    // Fall back to the active code page so paths produced by legacy narrow
    // APIs keep working when they are not valid UTF-8.
    const int fallback = ::MultiByteToWideChar(
        CP_ACP, 0, text.data(), static_cast<int>(text.size()), nullptr, 0);
    if (fallback <= 0) {
        return {};
    }
    std::wstring result(static_cast<std::size_t>(fallback), L'\0');
    (void)::MultiByteToWideChar(CP_ACP, 0, text.data(),
                                static_cast<int>(text.size()), result.data(),
                                fallback);
    return result;
}

[[nodiscard]] inline auto native_access(const FileOptions& options) noexcept -> DWORD {
    DWORD access = 0;
    if (options.read || (!options.read && !options.write)) {
        access |= GENERIC_READ;
    }
    if (options.write) {
        access |= options.append ? FILE_APPEND_DATA : GENERIC_WRITE;
    }
    return access;
}

[[nodiscard]] inline auto native_disposition(const FileOptions& options) noexcept -> DWORD {
    if (options.create_new) {
        return CREATE_NEW;
    }
    if (options.create && options.truncate) {
        return CREATE_ALWAYS;
    }
    if (options.create) {
        return OPEN_ALWAYS;
    }
    if (options.truncate) {
        return TRUNCATE_EXISTING;
    }
    return OPEN_EXISTING;
}

[[nodiscard]] inline auto requested_bytes(std::size_t size) noexcept -> DWORD {
    return size > static_cast<std::size_t>(MAXDWORD) ? MAXDWORD
                                                     : static_cast<DWORD>(size);
}

} // namespace detail

/// Open a regular file for overlapped I/O. The returned handle is suitable for
/// both IOCP submission and the blocking-pool fallback; the fallback only runs
/// before the handle is associated with a completion port.
[[nodiscard]] inline auto open_file(std::string_view path,
                                    const FileOptions& options) noexcept
    -> expected<NativeFile, error_code> {
    const std::wstring wide = detail::utf8_to_wide(path);
    if (wide.empty() && !path.empty()) {
        return fail(std::errc::invalid_argument);
    }
    const HANDLE handle = ::CreateFileW(
        wide.c_str(), detail::native_access(options),
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr,
        detail::native_disposition(options),
        FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED, nullptr);
    if (handle == INVALID_HANDLE_VALUE) {
        return fail(win32_error(::GetLastError()));
    }
    return handle;
}

/// Blocking positional read for a handle that is not associated with a
/// completion port. Overlapped handles signal the file handle when the
/// operation completes without an IOCP association.
[[nodiscard]] inline auto read_file_at(NativeFile file, std::uint64_t offset,
                                       void* buffer, std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    if (size == 0) {
        return std::size_t{0};
    }
    OVERLAPPED overlapped{};
    overlapped.Offset = static_cast<DWORD>(offset);
    overlapped.OffsetHigh = static_cast<DWORD>(offset >> 32);
    DWORD transferred = 0;
    if (::ReadFile(file, buffer, detail::requested_bytes(size), &transferred,
                   &overlapped) != FALSE) {
        return static_cast<std::size_t>(transferred);
    }
    const DWORD error = ::GetLastError();
    if (error == ERROR_HANDLE_EOF) {
        return std::size_t{0};
    }
    if (error != ERROR_IO_PENDING) {
        return fail(win32_error(error));
    }
    if (::WaitForSingleObject(file, INFINITE) != WAIT_OBJECT_0) {
        return fail(win32_error(::GetLastError()));
    }
    if (::GetOverlappedResult(file, &overlapped, &transferred, FALSE) == FALSE) {
        const DWORD result_error = ::GetLastError();
        if (result_error == ERROR_HANDLE_EOF) {
            return std::size_t{0};
        }
        return fail(win32_error(result_error));
    }
    return static_cast<std::size_t>(transferred);
}

[[nodiscard]] inline auto write_file_at(NativeFile file, std::uint64_t offset,
                                        const void* buffer, std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    if (size == 0) {
        return std::size_t{0};
    }
    OVERLAPPED overlapped{};
    // offset == ~0ULL sets both fields to 0xFFFFFFFF (append to end of file).
    overlapped.Offset = static_cast<DWORD>(offset);
    overlapped.OffsetHigh = static_cast<DWORD>(offset >> 32);
    DWORD transferred = 0;
    if (::WriteFile(file, buffer, detail::requested_bytes(size), &transferred,
                    &overlapped) != FALSE) {
        return static_cast<std::size_t>(transferred);
    }
    const DWORD error = ::GetLastError();
    if (error != ERROR_IO_PENDING) {
        return fail(win32_error(error));
    }
    if (::WaitForSingleObject(file, INFINITE) != WAIT_OBJECT_0) {
        return fail(win32_error(::GetLastError()));
    }
    if (::GetOverlappedResult(file, &overlapped, &transferred, FALSE) == FALSE) {
        return fail(win32_error(::GetLastError()));
    }
    return static_cast<std::size_t>(transferred);
}

[[nodiscard]] inline auto sync_file(NativeFile file) noexcept -> status<error_code> {
    if (::FlushFileBuffers(file) == FALSE) {
        return fail(win32_error(::GetLastError()));
    }
    return {};
}

[[nodiscard]] inline auto file_metadata(NativeFile file) noexcept
    -> expected<FileMetadata, error_code> {
    BY_HANDLE_FILE_INFORMATION info{};
    if (::GetFileInformationByHandle(file, &info) == FALSE) {
        return fail(win32_error(::GetLastError()));
    }
    const DWORD attributes = info.dwFileAttributes;
    FileMetadata result{};
    result.size = (static_cast<std::uint64_t>(info.nFileSizeHigh) << 32) |
                  static_cast<std::uint64_t>(info.nFileSizeLow);
    result.is_directory = (attributes & FILE_ATTRIBUTE_DIRECTORY) != 0;
    result.is_file = !result.is_directory &&
                     ::GetFileType(file) == FILE_TYPE_DISK;
    result.is_symlink = (attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
    return result;
}

inline void close_file(NativeFile file) noexcept {
    (void)::CloseHandle(file);
}

} // namespace muxio::pal

#endif // defined(_WIN32)
