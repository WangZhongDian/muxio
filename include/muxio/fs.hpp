#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/pal/fs.hpp>
#include <muxio/runtime/blocking_pool.hpp>

// The build option may be seen before `io/backend/driver.hpp` is included, so
// accept either spelling when deciding whether file completions are native.
#if defined(_WIN32)
#  define MUXIO_FS_NATIVE_IOCP 1
#  include <muxio/io/backend/iocp/file.hpp>
#elif defined(MUXIO_IO_BACKEND_URING) || defined(MUXIO_IO_URING)
#  define MUXIO_FS_NATIVE_URING 1
#  include <muxio/io/backend/uring/file.hpp>
#endif

namespace muxio::fs {

using OpenOptions = pal::FileOptions;
using Metadata = pal::FileMetadata;

/// Owning asynchronous regular-file handle. Operations are ordered by the
/// reading coroutine; one File should not be driven from two tasks at once.
class File {
public:
    File() noexcept = default;

    File(File&&) noexcept = default;
    File& operator=(File&&) noexcept = default;
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    ~File() = default;

    File(std::shared_ptr<pal::FileState> state) noexcept : state_(std::move(state)) {}

    [[nodiscard]] bool valid() const noexcept {
        return state_ != nullptr && state_->native() != pal::invalid_file;
    }

    [[nodiscard]] pal::NativeFile native_handle() const noexcept {
        return state_ != nullptr ? state_->native() : pal::invalid_file;
    }

    [[nodiscard]] auto read(std::span<std::byte> buffer)
        -> task<expected<std::size_t, error_code>> {
        auto result = co_await read_at(buffer, offset_);
        if (result && *result != 0) {
            offset_ += *result;
        }
        co_return result;
    }

    [[nodiscard]] auto read_at(std::span<std::byte> buffer, std::uint64_t offset)
        -> task<expected<std::size_t, error_code>> {
        const auto check = validate();
        if (!check) {
            co_return fail(check.error());
        }
#if defined(MUXIO_FS_NATIVE_URING)
        co_return co_await io::detail::uring_file_read(native_handle(), offset,
                                                       buffer.data(), buffer.size());
#elif defined(MUXIO_FS_NATIVE_IOCP)
        if (buffer.empty()) {
            co_return std::size_t{0};
        }
        co_return co_await io::detail::iocp_file_read(state_, offset, buffer.data(),
                                                      buffer.size());
#else
        if (buffer.empty()) {
            co_return std::size_t{0};
        }
        auto storage = std::make_shared<std::vector<std::byte>>(buffer.size());
        auto state = state_;
        auto handle = spawn_blocking([state, storage, offset, size = buffer.size()] {
            std::lock_guard lock{state->io_mutex};
            return pal::read_file_at(state->native(), offset, storage->data(), size);
        });
        if (!handle) {
            co_return fail(handle.error());
        }
        auto read = co_await std::move(*handle);
        if (!read) {
            co_return fail(read.error());
        }
        if (!*read) {
            co_return fail((*read).error());
        }
        if (**read > buffer.size()) {
            co_return fail(std::errc::value_too_large);
        }
        std::memcpy(buffer.data(), storage->data(), **read);
        co_return **read;
#endif
    }

    [[nodiscard]] auto write(std::span<const std::byte> buffer)
        -> task<expected<std::size_t, error_code>> {
        auto result = co_await write_at(buffer, offset_);
        if (result && *result != 0) {
            offset_ += *result;
        }
        co_return result;
    }

    [[nodiscard]] auto write_at(std::span<const std::byte> buffer, std::uint64_t offset)
        -> task<expected<std::size_t, error_code>> {
        const auto check = validate();
        if (!check) {
            co_return fail(check.error());
        }
#if defined(MUXIO_FS_NATIVE_URING)
        co_return co_await io::detail::uring_file_write(native_handle(), offset,
                                                        buffer.data(), buffer.size());
#elif defined(MUXIO_FS_NATIVE_IOCP)
        if (buffer.empty()) {
            co_return std::size_t{0};
        }
        co_return co_await io::detail::iocp_file_write(state_, offset, buffer.data(),
                                                       buffer.size());
#else
        if (buffer.empty()) {
            co_return std::size_t{0};
        }
        auto storage = std::make_shared<std::vector<std::byte>>(buffer.begin(),
                                                                 buffer.end());
        auto state = state_;
        auto handle = spawn_blocking([state, storage, offset, size = buffer.size()] {
            std::lock_guard lock{state->io_mutex};
            return pal::write_file_at(state->native(), offset, storage->data(), size);
        });
        if (!handle) {
            co_return fail(handle.error());
        }
        auto written = co_await std::move(*handle);
        if (!written) {
            co_return fail(written.error());
        }
        if (!*written) {
            co_return fail((*written).error());
        }
        co_return **written;
#endif
    }

    [[nodiscard]] auto sync() -> task<status<error_code>> {
        if (!valid()) {
            co_return fail(std::errc::bad_file_descriptor);
        }
#if defined(MUXIO_FS_NATIVE_URING)
        co_return co_await io::detail::uring_file_sync(native_handle());
#else
        auto state = state_;
        auto handle = spawn_blocking([state] {
            return pal::sync_file(state->native());
        });
        if (!handle) {
            co_return fail(handle.error());
        }
        auto synced = co_await std::move(*handle);
        if (!synced) {
            co_return fail(synced.error());
        }
        co_return std::move(*synced);
#endif
    }

    /// Close the native descriptor now. An operation that still holds the
    /// shared state observes the closed descriptor instead of a descriptor
    /// number that the process may already have recycled.
    void close() noexcept {
        if (state_ != nullptr) {
            state_->close();
        }
        state_.reset();
    }

    [[nodiscard]] auto metadata() const -> expected<Metadata, error_code> {
        if (!valid()) {
            return fail(std::errc::bad_file_descriptor);
        }
        return pal::file_metadata(native_handle());
    }

private:
    [[nodiscard]] auto validate() const noexcept -> status<error_code> {
        if (state_ == nullptr || state_->native() == pal::invalid_file) {
            return fail(std::errc::bad_file_descriptor);
        }
        return {};
    }

    std::shared_ptr<pal::FileState> state_{};
    std::uint64_t offset_ = 0;
};

[[nodiscard]] inline auto open(std::string path, OpenOptions options = {})
    -> task<expected<File, error_code>> {
#if defined(MUXIO_FS_NATIVE_URING)
    auto opened = co_await io::detail::uring_file_open(std::move(path),
                                                       pal::file_flags(options));
    if (!opened) {
        co_return fail(opened.error());
    }
    co_return File{std::make_shared<pal::FileState>(*opened)};
#else
    // Windows has no overlapped open and readiness backends have no native
    // file completion, so opening stays on the blocking pool. The worker wraps
    // the descriptor in its owning FileState: if the awaiting coroutine is
    // cancelled before it observes the result, destroying the abandoned result
    // closes the descriptor instead of leaking a bare integer.
    auto handle = spawn_blocking([path = std::move(path), options]()
        -> expected<std::shared_ptr<pal::FileState>, error_code> {
        auto opened = pal::open_file(path, options);
        if (!opened) {
            return fail(opened.error());
        }
        return std::make_shared<pal::FileState>(*opened);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto opened = co_await std::move(*handle);
    if (!opened) {
        co_return fail(opened.error());
    }
    if (!*opened) {
        co_return fail((*opened).error());
    }
    co_return File{std::move(**opened)};
#endif
}

[[nodiscard]] inline auto read(std::string path)
    -> task<expected<std::string, error_code>> {
    using result_type = expected<std::string, error_code>;
    auto opened = co_await open(std::move(path), OpenOptions{.read = true});
    if (!opened) {
        co_return fail(opened.error());
    }
    std::string contents;
    std::array<std::byte, 64 * 1024> buffer{};
    while (true) {
        auto n = co_await opened->read(buffer);
        if (!n) {
            co_return fail(n.error());
        }
        if (*n == 0) {
            break;
        }
        contents.append(reinterpret_cast<const char*>(buffer.data()), *n);
    }
    co_return result_type{std::move(contents)};
}

[[nodiscard]] inline auto write(std::string path, std::span<const std::byte> contents,
                                OpenOptions options = {}) -> task<status<error_code>> {
    options.write = true;
    options.read = false;
    options.create = true;
    if (!options.append) {
        options.truncate = true;
    }
    auto opened = co_await open(std::move(path), options);
    if (!opened) {
        co_return fail(opened.error());
    }
    // `File::write_at` deliberately permits short writes. The one-shot façade
    // must either persist the whole buffer or report the error; otherwise a
    // partially written file is silently reported as success.
    std::size_t total = 0;
    while (total < contents.size()) {
        auto written = co_await opened->write(contents.subspan(total));
        if (!written) {
            co_return fail(written.error());
        }
        if (*written == 0) {
            co_return fail(std::errc::io_error);
        }
        total += *written;
    }
    co_return status<error_code>{};
}

[[nodiscard]] inline auto write(std::string path, std::string_view contents,
                                OpenOptions options = {}) -> task<status<error_code>> {
    return write(std::move(path),
                 std::span<const std::byte>{
                     reinterpret_cast<const std::byte*>(contents.data()),
                     contents.size()},
                 options);
}

[[nodiscard]] inline auto append(std::string path, std::span<const std::byte> contents)
    -> task<status<error_code>> {
    return write(std::move(path), contents,
                 OpenOptions{.read = false, .create = true, .append = true});
}

[[nodiscard]] inline auto append(std::string path, std::string_view contents)
    -> task<status<error_code>> {
    return append(std::move(path),
                  std::span<const std::byte>{
                      reinterpret_cast<const std::byte*>(contents.data()),
                      contents.size()});
}

[[nodiscard]] inline auto metadata(std::string path)
    -> task<expected<Metadata, error_code>> {
    auto handle = spawn_blocking([path = std::move(path)] {
        return pal::path_metadata(path);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return fail(result.error());
    }
    co_return std::move(*result);
}

[[nodiscard]] inline auto create_dir(std::string path) -> task<status<error_code>> {
    auto handle = spawn_blocking([path = std::move(path)] {
        return pal::create_directory(path);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return fail(result.error());
    }
    co_return std::move(*result);
}

[[nodiscard]] inline auto create_dir_all(std::string path) -> task<status<error_code>> {
    auto handle = spawn_blocking([path = std::move(path)] {
        return pal::create_directories(path);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return fail(result.error());
    }
    co_return std::move(*result);
}

[[nodiscard]] inline auto remove_file(std::string path) -> task<status<error_code>> {
    auto handle = spawn_blocking([path = std::move(path)] {
        return pal::remove_file(path);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return fail(result.error());
    }
    co_return std::move(*result);
}

[[nodiscard]] inline auto remove_dir_all(std::string path) -> task<status<error_code>> {
    auto handle = spawn_blocking([path = std::move(path)] {
        return pal::remove_all(path);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return fail(result.error());
    }
    co_return std::move(*result);
}

[[nodiscard]] inline auto rename_file(std::string from, std::string to)
    -> task<status<error_code>> {
    auto handle = spawn_blocking([from = std::move(from), to = std::move(to)] {
        return pal::rename_file(from, to);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return fail(result.error());
    }
    co_return std::move(*result);
}

[[nodiscard]] inline auto copy_file(std::string from, std::string to)
    -> task<status<error_code>> {
    auto handle = spawn_blocking([from = std::move(from), to = std::move(to)] {
        return pal::copy_file(from, to);
    });
    if (!handle) {
        co_return fail(handle.error());
    }
    auto result = co_await std::move(*handle);
    if (!result) {
        co_return fail(result.error());
    }
    co_return std::move(*result);
}

} // namespace muxio::fs
