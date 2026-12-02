#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <cstring>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#if defined(_WIN32)
#  include <fcntl.h>
#  include <io.h>
#  include <sys/stat.h>
#else
#  include <fcntl.h>
#  include <sys/stat.h>
#  include <unistd.h>
#endif

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/pal/socket.hpp>
#include <muxio/runtime/blocking_pool.hpp>

// The build option may be seen before `io/backend/driver.hpp` is included, so
// accept either spelling when deciding whether file completions are native.
#if defined(MUXIO_IO_BACKEND_URING) || defined(MUXIO_IO_URING)
#  define MUXIO_FS_NATIVE_URING 1
#  include <muxio/io/backend/uring/driver.hpp>
#  include <muxio/runtime/context.hpp>
#endif

namespace muxio::fs {

struct OpenOptions {
    bool read = true;
    bool write = false;
    bool create = false;
    bool truncate = false;
    bool append = false;
    bool create_new = false;
};

struct Metadata {
    std::uint64_t size = 0;
    bool is_file = false;
    bool is_directory = false;
    bool is_symlink = false;
};

namespace detail {

[[nodiscard]] inline auto open_flags(OpenOptions options) noexcept -> int {
#if defined(_WIN32)
    int flags = _O_BINARY;
    if (options.read && options.write) {
        flags |= _O_RDWR;
    } else if (options.write) {
        flags |= _O_WRONLY;
    } else {
        flags |= _O_RDONLY;
    }
    if (options.create || options.create_new) {
        flags |= _O_CREAT;
    }
    if (options.create_new) {
        flags |= _O_EXCL;
    }
    if (options.truncate) {
        flags |= _O_TRUNC;
    }
    if (options.append) {
        flags |= _O_APPEND;
    }
#  if defined(_O_NOINHERIT)
    flags |= _O_NOINHERIT;
#  endif
    return flags;
#else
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
#endif
}

struct FileState {
    explicit FileState(pal::NativeSocket native) noexcept : fd(native) {}
    FileState(const FileState&) = delete;
    FileState& operator=(const FileState&) = delete;

    ~FileState() {
        const pal::NativeSocket native = fd.exchange(pal::invalid_socket);
        if (native != pal::invalid_socket) {
            (void)close_descriptor(native);
        }
    }

    [[nodiscard]] static auto close_descriptor(pal::NativeSocket native) noexcept -> int {
#if defined(_WIN32)
        return ::_close(static_cast<int>(native));
#else
        return ::close(native);
#endif
    }

    std::atomic<pal::NativeSocket> fd{pal::invalid_socket};
    std::mutex io_mutex{};
};

[[nodiscard]] inline auto open_blocking(std::string path, int flags) noexcept
    -> expected<pal::NativeSocket, error_code> {
#if defined(_WIN32)
    const int fd = ::_open(path.c_str(), flags, _S_IREAD | _S_IWRITE);
    if (fd < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
#else
    int fd;
    do {
        fd = ::open(path.c_str(), flags, 0644);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
#endif
    return static_cast<pal::NativeSocket>(fd);
}

[[nodiscard]] inline auto read_blocking(pal::NativeSocket native, std::uint64_t offset,
                                        void* buffer, std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    if (size == 0) {
        return std::size_t{0};
    }
#if defined(_WIN32)
    const int fd = static_cast<int>(native);
    if (::_lseeki64(fd, static_cast<__int64>(offset), SEEK_SET) < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
    const int n = ::_read(fd, buffer, static_cast<unsigned>(size));
    if (n < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
    return static_cast<std::size_t>(n);
#else
    ssize_t n;
    do {
        n = ::pread(native, buffer, size, static_cast<off_t>(offset));
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
    return static_cast<std::size_t>(n);
#endif
}

[[nodiscard]] inline auto write_blocking(pal::NativeSocket native, std::uint64_t offset,
                                         const void* buffer, std::size_t size) noexcept
    -> expected<std::size_t, error_code> {
    if (size == 0) {
        return std::size_t{0};
    }
#if defined(_WIN32)
    const int fd = static_cast<int>(native);
    if (::_lseeki64(fd, static_cast<__int64>(offset), SEEK_SET) < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
    const int n = ::_write(fd, buffer, static_cast<unsigned>(size));
    if (n < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
    return static_cast<std::size_t>(n);
#else
    ssize_t n;
    do {
        n = ::pwrite(native, buffer, size, static_cast<off_t>(offset));
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
    return static_cast<std::size_t>(n);
#endif
}

[[nodiscard]] inline auto sync_blocking(pal::NativeSocket native) noexcept
    -> status<error_code> {
#if defined(_WIN32)
    const int fd = static_cast<int>(native);
    if (::_commit(fd) != 0) {
        return fail(error_code{errno, std::generic_category()});
    }
#else
    int result;
    do {
        result = ::fsync(native);
    } while (result < 0 && errno == EINTR);
    if (result < 0) {
        return fail(error_code{errno, std::generic_category()});
    }
#endif
    return {};
}

} // namespace detail

#if defined(MUXIO_FS_NATIVE_URING)

namespace detail {

/// io_uring file operation. Mirrors the socket completion protocol: the
/// request node lives in the coroutine frame, and cancellation waits for the
/// kernel to stop referencing the buffer before the frame is released.
class UringFileOperation {
public:
    UringFileOperation() noexcept {
        cancellation_.ctx = this;
        cancellation_.fn = [](muxio::detail::CancellationNode* node) noexcept {
            auto* self = static_cast<UringFileOperation*>(node->ctx);
            const Waker wake = self->waker_;
            self->cancelled_ = true;
            wake.wake();
        };
    }

    UringFileOperation(const UringFileOperation&) = delete;
    UringFileOperation& operator=(const UringFileOperation&) = delete;
    ~UringFileOperation() { release(); }

    enum class Kind : std::uint8_t { open, read, write, sync };

    [[nodiscard]] bool await_ready() const noexcept { return false; }

    template <muxio::PromiseWithWaker Promise>
        requires muxio::PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> h) noexcept {
        runtime_ = h.promise().runtime();
        control_ = &h.promise().control();
        waker_ = h.promise().waker();
        events_ = &runtime_->events();
        if (control_->cancellation_pending()) {
            cancelled_ = true;
            return false;
        }
        if (!h.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        request_.waker = waker_;
        auto submitted = events_->driver().submit(&request_, [this](io_uring_sqe& sqe) {
            switch (kind_) {
            case Kind::open:
                sqe.opcode = IORING_OP_OPENAT;
                sqe.fd = AT_FDCWD;
                sqe.addr = reinterpret_cast<std::uint64_t>(path_.c_str());
                sqe.open_flags = static_cast<std::uint32_t>(flags_);
                sqe.len = 0644;
                break;
            case Kind::read:
                sqe.opcode = IORING_OP_READ;
                sqe.fd = fd_;
                sqe.addr = reinterpret_cast<std::uint64_t>(buffer_);
                sqe.len = static_cast<std::uint32_t>(size_);
                sqe.off = offset_;
                break;
            case Kind::write:
                sqe.opcode = IORING_OP_WRITE;
                sqe.fd = fd_;
                sqe.addr = reinterpret_cast<std::uint64_t>(buffer_);
                sqe.len = static_cast<std::uint32_t>(size_);
                sqe.off = offset_;
                break;
            case Kind::sync:
                sqe.opcode = IORING_OP_FSYNC;
                sqe.fd = fd_;
                break;
            }
        });
        if (!submitted) {
            result_ = fail(submitted.error());
            return false;
        }
        submitted_ = true;
        return true;
    }

    [[nodiscard]] auto await_resume() noexcept -> expected<std::size_t, error_code> {
        (void)cancellation_.disarm();
        if (cancelled_ || (control_ != nullptr && control_->cancellation_pending())) {
            return fail(std::errc::operation_canceled);
        }
        if (!submitted_) {
            return std::move(result_);
        }
        while (!request_.done.load(std::memory_order_acquire)) {
            if (events_ != nullptr && events_->driver().stopped()) {
                return fail(std::errc::operation_canceled);
            }
            std::this_thread::yield();
        }
        const int result = request_.result;
        request_.result = -EINPROGRESS;
        if (result < 0) {
            return fail(error_code{-result, std::generic_category()});
        }
        return static_cast<std::size_t>(result);
    }

    void configure_open(std::string path, int flags) noexcept {
        kind_ = Kind::open;
        path_ = std::move(path);
        fd_ = AT_FDCWD;
        flags_ = flags;
    }

    void configure_io(Kind kind, pal::NativeSocket fd, std::uint64_t offset,
                      void* buffer, std::size_t size) noexcept {
        kind_ = kind;
        fd_ = fd;
        offset_ = offset;
        buffer_ = buffer;
        size_ = size;
    }

private:
    void release() noexcept {
        (void)cancellation_.disarm();
        if (!submitted_) {
            return;
        }
        submitted_ = false;
        if (events_ == nullptr || request_.done.load(std::memory_order_acquire)) {
            return;
        }
        auto& driver = events_->driver();
        if (driver.stopped()) {
            return;
        }
        (void)driver.cancel(&request_);
        const bool inline_reactor = !events_->background();
        while (!request_.done.load(std::memory_order_acquire)) {
            if (driver.stopped()) {
                return;
            }
            if (inline_reactor) {
                (void)events_->poll_inline();
            } else {
                std::this_thread::yield();
            }
        }
    }

    muxio::io::uring::Request request_{};
    RuntimeContext* runtime_ = nullptr;
    EventLoop* events_ = nullptr;
    muxio::detail::TaskControl* control_ = nullptr;
    Waker waker_{};
    muxio::detail::CancellationNode cancellation_{};
    expected<std::size_t, error_code> result_ = fail(std::errc::operation_in_progress);
    Kind kind_ = Kind::read;
    pal::NativeSocket fd_ = pal::invalid_socket;
    std::uint64_t offset_ = 0;
    void* buffer_ = nullptr;
    std::size_t size_ = 0;
    int flags_ = 0;
    std::string path_;
    bool submitted_ = false;
    bool cancelled_ = false;
};

inline auto uring_open(std::string path, int flags) noexcept
    -> task<expected<pal::NativeSocket, error_code>> {
    UringFileOperation operation;
    operation.configure_open(std::move(path), flags);
    auto result = co_await operation;
    if (!result) {
        co_return fail(result.error());
    }
    co_return static_cast<pal::NativeSocket>(*result);
}

inline auto uring_read(pal::NativeSocket fd, std::uint64_t offset, void* buffer,
                       std::size_t size) noexcept
    -> task<expected<std::size_t, error_code>> {
    UringFileOperation operation;
    operation.configure_io(UringFileOperation::Kind::read, fd, offset, buffer, size);
    co_return co_await operation;
}

inline auto uring_write(pal::NativeSocket fd, std::uint64_t offset, const void* buffer,
                        std::size_t size) noexcept
    -> task<expected<std::size_t, error_code>> {
    UringFileOperation operation;
    operation.configure_io(UringFileOperation::Kind::write, fd, offset,
                           const_cast<void*>(buffer), size);
    co_return co_await operation;
}

inline auto uring_sync(pal::NativeSocket fd) noexcept -> task<status<error_code>> {
    UringFileOperation operation;
    operation.configure_io(UringFileOperation::Kind::sync, fd, 0, nullptr, 0);
    auto result = co_await operation;
    if (!result) {
        co_return fail(result.error());
    }
    co_return status<error_code>{};
}

} // namespace detail

#endif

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

    File(std::shared_ptr<detail::FileState> state) noexcept : state_(std::move(state)) {}

    [[nodiscard]] bool valid() const noexcept {
        return state_ != nullptr &&
               state_->fd.load(std::memory_order_acquire) != pal::invalid_socket;
    }

    [[nodiscard]] pal::NativeSocket native_handle() const noexcept {
        return state_ != nullptr ? state_->fd.load(std::memory_order_acquire)
                                 : pal::invalid_socket;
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
        co_return co_await detail::uring_read(native_handle(), offset, buffer.data(),
                                              buffer.size());
#else
        if (buffer.empty()) {
            co_return std::size_t{0};
        }
        auto storage = std::make_shared<std::vector<std::byte>>(buffer.size());
        auto state = state_;
        auto handle = spawn_blocking([state, storage, offset, size = buffer.size()] {
            std::lock_guard lock{state->io_mutex};
            return detail::read_blocking(state->fd.load(std::memory_order_acquire),
                                         offset, storage->data(), size);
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
        co_return co_await detail::uring_write(native_handle(), offset, buffer.data(),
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
            return detail::write_blocking(state->fd.load(std::memory_order_acquire),
                                          offset, storage->data(), size);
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
        co_return co_await detail::uring_sync(native_handle());
#else
        auto state = state_;
        auto handle = spawn_blocking([state] {
            return detail::sync_blocking(state->fd.load(std::memory_order_acquire));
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

    /// Close now. The descriptor stays alive until an already-running fallback
    /// operation releases its shared state.
    void close() noexcept { state_.reset(); }

    [[nodiscard]] auto metadata() const -> expected<Metadata, error_code> {
        if (!valid()) {
            return fail(std::errc::bad_file_descriptor);
        }
#if defined(_WIN32)
        struct _stat64 info{};
        if (::_fstat64(static_cast<int>(native_handle()), &info) != 0) {
            return fail(error_code{errno, std::generic_category()});
        }
        return Metadata{.size = static_cast<std::uint64_t>(info.st_size),
                        .is_file = (info.st_mode & _S_IFREG) != 0,
                        .is_directory = (info.st_mode & _S_IFDIR) != 0,
                        .is_symlink = false};
#else
        struct stat info{};
        if (::fstat(native_handle(), &info) != 0) {
            return fail(error_code{errno, std::generic_category()});
        }
        return Metadata{.size = static_cast<std::uint64_t>(info.st_size),
                        .is_file = S_ISREG(info.st_mode),
                        .is_directory = S_ISDIR(info.st_mode),
                        .is_symlink = S_ISLNK(info.st_mode)};
#endif
    }

private:
    using result_type_of_buffer = status<error_code>;

    [[nodiscard]] auto validate() const noexcept -> status<error_code> {
        if (state_ == nullptr ||
            state_->fd.load(std::memory_order_acquire) == pal::invalid_socket) {
            return fail(std::errc::bad_file_descriptor);
        }
        return {};
    }

    std::shared_ptr<detail::FileState> state_{};
    std::uint64_t offset_ = 0;
};

[[nodiscard]] inline auto open(std::string path, OpenOptions options = {})
    -> task<expected<File, error_code>> {
    const int flags = detail::open_flags(options);
#if defined(MUXIO_FS_NATIVE_URING)
    auto opened = co_await detail::uring_open(std::move(path), flags);
    if (!opened) {
        co_return fail(opened.error());
    }
    co_return File{std::make_shared<detail::FileState>(*opened)};
#else
    auto handle = spawn_blocking([path = std::move(path), flags] {
        return detail::open_blocking(path, flags);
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
    co_return File{std::make_shared<detail::FileState>(**opened)};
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
    auto written = co_await opened->write(contents);
    if (!written) {
        co_return fail(written.error());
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
        std::error_code error;
        const auto status = std::filesystem::status(path, error);
        if (error) {
            return expected<Metadata, error_code>{fail(error)};
        }
        Metadata result{};
        result.is_file = std::filesystem::is_regular_file(status);
        result.is_directory = std::filesystem::is_directory(status);
        result.is_symlink = std::filesystem::is_symlink(status);
        if (result.is_file) {
            result.size = std::filesystem::file_size(path, error);
            if (error) {
                return expected<Metadata, error_code>{fail(error)};
            }
        }
        return expected<Metadata, error_code>{result};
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
        std::error_code error;
        std::filesystem::create_directory(path, error);
        return error ? status<error_code>{fail(error)} : status<error_code>{};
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
        std::error_code error;
        std::filesystem::create_directories(path, error);
        return error ? status<error_code>{fail(error)} : status<error_code>{};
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
        std::error_code error;
        std::filesystem::remove(path, error);
        return error ? status<error_code>{fail(error)} : status<error_code>{};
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
        std::error_code error;
        std::filesystem::remove_all(path, error);
        return error ? status<error_code>{fail(error)} : status<error_code>{};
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
        std::error_code error;
        std::filesystem::rename(from, to, error);
        return error ? status<error_code>{fail(error)} : status<error_code>{};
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
        std::error_code error;
        std::filesystem::copy_file(from, to,
                                   std::filesystem::copy_options::overwrite_existing,
                                   error);
        return error ? status<error_code>{fail(error)} : status<error_code>{};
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
