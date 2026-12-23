#pragma once

// POSIX-only PAL. Keep the body inert when an editor parses this header on
// Windows.
#if !defined(_WIN32)

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <expected>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/pal/fs_types.hpp>

namespace muxio::pal {

using NativeFile = int;
inline constexpr NativeFile invalid_file = -1;

namespace detail {

[[nodiscard]] inline auto file_error() noexcept -> error_code {
    return error_code{errno, std::generic_category()};
}

} // namespace detail

/// Translate portable open options into POSIX `open(2)` flags.
[[nodiscard]] inline auto file_flags(const FileOptions& options) noexcept -> int {
    int flags = 0;
    if (options.read && options.write) {
        flags |= O_RDWR;
    } else if (options.write) {
        flags |= O_WRONLY;
    } else {
        flags |= O_RDONLY;
    }
    if (options.create || options.create_new) {
        flags |= O_CREAT;
    }
    if (options.create_new) {
        flags |= O_EXCL;
    }
    if (options.truncate) {
        flags |= O_TRUNC;
    }
    if (options.append) {
        flags |= O_APPEND;
    }
    flags |= O_CLOEXEC;
    return flags;
}

[[nodiscard]] inline auto open_file(std::string_view path,
                                    const FileOptions& options) noexcept
    -> expected<NativeFile, error_code> {
    const std::string owned{path};
    int fd;
    do {
        fd = ::open(owned.c_str(), file_flags(options), 0644);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        return fail(detail::file_error());
    }
    return fd;
}

[[nodiscard]] inline auto read_file_at(NativeFile file, std::uint64_t offset,
                                       void* buffer, std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    if (size == 0) {
        return std::size_t{0};
    }
    ssize_t result;
    do {
        result = ::pread(file, buffer, size, static_cast<off_t>(offset));
    } while (result < 0 && errno == EINTR);
    if (result < 0) {
        return fail(detail::file_error());
    }
    return static_cast<std::size_t>(result);
}

[[nodiscard]] inline auto write_file_at(NativeFile file, std::uint64_t offset,
                                        const void* buffer, std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    if (size == 0) {
        return std::size_t{0};
    }
    ssize_t result;
    do {
        // `~0` selects append-to-EOF: pwrite(2) is not allowed on O_APPEND
        // descriptors on Darwin/BSD (returns EINVAL), whereas write(2) honors
        // O_APPEND atomically.
        result = offset == ~std::uint64_t{0}
                     ? ::write(file, buffer, size)
                     : ::pwrite(file, buffer, size, static_cast<off_t>(offset));
    } while (result < 0 && errno == EINTR);
    if (result < 0) {
        return fail(detail::file_error());
    }
    return static_cast<std::size_t>(result);
}

[[nodiscard]] inline auto sync_file(NativeFile file) noexcept -> status<error_code> {
    int result;
    do {
        result = ::fsync(file);
    } while (result < 0 && errno == EINTR);
    if (result < 0) {
        return fail(detail::file_error());
    }
    return {};
}

[[nodiscard]] inline auto file_metadata(NativeFile file) noexcept
    -> expected<FileMetadata, error_code> {
    struct stat info {};
    if (::fstat(file, &info) != 0) {
        return fail(detail::file_error());
    }
    return FileMetadata{
        .size = static_cast<std::uint64_t>(info.st_size),
        .is_file = S_ISREG(info.st_mode),
        .is_directory = S_ISDIR(info.st_mode),
        .is_symlink = S_ISLNK(info.st_mode),
    };
}

inline void close_file(NativeFile file) noexcept {
    (void)::close(file);
}

} // namespace muxio::pal

#endif // !defined(_WIN32)
