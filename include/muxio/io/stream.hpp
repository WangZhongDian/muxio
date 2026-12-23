#pragma once

#include <algorithm>
#include <array>
#include <concepts>
#include <cstddef>
#include <cstring>
#include <expected>
#include <string>
#include <string_view>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>

namespace muxio::io {

namespace detail {

template <typename Awaiter>
concept ByteTransferAwaiter =
    Awaitable<Awaiter> &&
    std::same_as<decltype(muxio::detail::get_awaiter(std::declval<Awaiter>()).await_resume()),
                 expected<std::size_t, error_code>>;

} // namespace detail

/// A byte-stream source. `read` is a single-use awaiter; callers compose it
/// with tasks when they need a reusable operation.
template <typename S>
concept AsyncRead = requires(S& stream, void* buffer, std::size_t size) {
    { stream.read(buffer, size) } -> detail::ByteTransferAwaiter;
};

/// A byte-stream sink. `write` is a single-use awaiter.
template <typename S>
concept AsyncWrite = requires(S& stream, const void* buffer, std::size_t size) {
    { stream.write(buffer, size) } -> detail::ByteTransferAwaiter;
};

/// Buffered reader decorator. The underlying stream stays an unbuffered byte
/// stream, so mixing raw reads with buffered reads is an explicit user error
/// rather than silent data loss inside the stream object.
template <AsyncRead S>
class BufReader {
public:
    static constexpr std::size_t default_capacity = 8 * 1024;

    explicit BufReader(S stream, std::size_t capacity = default_capacity)
        : stream_(std::move(stream)), capacity_(capacity == 0 ? 1 : capacity) {
        buffer_.reserve(capacity_);
    }

    BufReader(const BufReader&) = delete;
    BufReader& operator=(const BufReader&) = delete;
    BufReader(BufReader&&) noexcept = default;
    BufReader& operator=(BufReader&&) noexcept = default;

    [[nodiscard]] S& stream() noexcept { return stream_; }
    [[nodiscard]] const S& stream() const noexcept { return stream_; }

    [[nodiscard]] auto read(void* buffer, std::size_t size)
        -> task<expected<std::size_t, error_code>> {
        using result_type = expected<std::size_t, error_code>;
        if (buffer_.empty()) {
            co_return co_await stream_.read(buffer, size);
        }
        // Serving buffered bytes is an always-ready path and must still
        // participate in the cooperative budget; otherwise a caller that keeps
        // reading buffered data can monopolize its worker. Check the sticky
        // request before consuming so a cancelled reader does not lose bytes.
        auto point = co_await cancellation_point();
        if (!point) {
            co_return result_type{fail(point.error())};
        }
        const std::size_t copied = std::min(size, buffer_.size());
        std::memcpy(buffer, buffer_.data(), copied);
        buffer_.erase(0, copied);
        co_return result_type{copied};
    }

    [[nodiscard]] auto read_until(char delimiter, std::size_t limit = 64 * 1024)
        -> task<expected<std::string, error_code>> {
        using result_type = expected<std::string, error_code>;
        while (true) {
            if (const std::size_t position = buffer_.find(delimiter);
                position != std::string::npos) {
                if (position + 1 > limit) {
                    co_return result_type{fail(std::errc::message_size)};
                }
                std::string result = buffer_.substr(0, position + 1);
                buffer_.erase(0, position + 1);
                co_return result_type{std::move(result)};
            }
            if (buffer_.size() >= limit) {
                co_return result_type{fail(std::errc::message_size)};
            }
            auto filled = co_await fill();
            if (!filled) {
                co_return result_type{fail(filled.error())};
            }
            if (*filled == 0) {
                co_return result_type{fail(muxio::detail::no_message_available_ec())};
            }
        }
    }

    [[nodiscard]] auto read_line(std::size_t limit = 64 * 1024)
        -> task<expected<std::string, error_code>> {
        return read_until('\n', limit);
    }

    [[nodiscard]] auto read_exactly(void* buffer, std::size_t size)
        -> task<expected<std::size_t, error_code>> {
        using result_type = expected<std::size_t, error_code>;
        auto* out = static_cast<char*>(buffer);
        std::size_t total = 0;
        while (total < size) {
            auto read_result = co_await read(out + total, size - total);
            if (!read_result) {
                co_return result_type{fail(read_result.error())};
            }
            if (*read_result == 0) {
                co_return result_type{fail(muxio::detail::no_message_available_ec())};
            }
            total += *read_result;
        }
        co_return result_type{total};
    }

    /// Bytes already buffered and not yet consumed.
    [[nodiscard]] std::string_view buffered() const noexcept { return buffer_; }

private:
    [[nodiscard]] auto fill() -> task<expected<std::size_t, error_code>> {
        using result_type = expected<std::size_t, error_code>;
        auto read_result = co_await stream_.read(scratch_.data(), scratch_.size());
        if (!read_result) {
            co_return result_type{fail(read_result.error())};
        }
        if (*read_result != 0) {
            buffer_.append(scratch_.data(), *read_result);
        }
        co_return *read_result;
    }

    S stream_;
    std::string buffer_;
    std::size_t capacity_;
    std::array<char, 4096> scratch_{};
};

/// Buffered writer decorator. Small writes accumulate in memory and are flushed
/// by an explicit flush() or when the buffer would exceed its capacity.
template <AsyncWrite S>
class BufWriter {
public:
    static constexpr std::size_t default_capacity = 8 * 1024;

    explicit BufWriter(S stream, std::size_t capacity = default_capacity)
        : stream_(std::move(stream)), capacity_(capacity == 0 ? 1 : capacity) {
        buffer_.reserve(capacity_);
    }

    BufWriter(const BufWriter&) = delete;
    BufWriter& operator=(const BufWriter&) = delete;
    BufWriter(BufWriter&&) noexcept = default;
    BufWriter& operator=(BufWriter&&) noexcept = default;

    [[nodiscard]] S& stream() noexcept { return stream_; }
    [[nodiscard]] const S& stream() const noexcept { return stream_; }

    [[nodiscard]] auto write(const void* buffer, std::size_t size)
        -> task<expected<std::size_t, error_code>> {
        using result_type = expected<std::size_t, error_code>;
        if (size >= capacity_) {
            auto flushed = co_await flush();
            if (!flushed) {
                co_return result_type{fail(flushed.error())};
            }
            co_return co_await stream_.write(buffer, size);
        }
        if (buffer_.size() + size > capacity_) {
            auto flushed = co_await flush();
            if (!flushed) {
                co_return result_type{fail(flushed.error())};
            }
        }
        buffer_.append(static_cast<const char*>(buffer), size);
        co_return result_type{size};
    }

    [[nodiscard]] auto write_all(std::string_view data)
        -> task<status<error_code>> {
        using result_type = status<error_code>;
        std::size_t sent = 0;
        while (sent < data.size()) {
            auto written = co_await write(data.data() + sent, data.size() - sent);
            if (!written) {
                co_return result_type{fail(written.error())};
            }
            if (*written == 0) {
                co_return result_type{fail(std::errc::broken_pipe)};
            }
            sent += *written;
        }
        co_return result_type{};
    }

    [[nodiscard]] auto flush() -> task<status<error_code>> {
        using result_type = status<error_code>;
        // Keep the buffer intact until it has been fully written. A failed or
        // partial flush leaves the unsent suffix for an explicit retry instead
        // of silently dropping user data.
        std::size_t sent = 0;
        while (sent < buffer_.size()) {
            auto written =
                co_await stream_.write(buffer_.data() + sent, buffer_.size() - sent);
            if (!written) {
                buffer_.erase(0, sent);
                co_return result_type{fail(written.error())};
            }
            if (*written == 0) {
                buffer_.erase(0, sent);
                co_return result_type{fail(std::errc::broken_pipe)};
            }
            sent += *written;
        }
        buffer_.clear();
        co_return result_type{};
    }

    [[nodiscard]] std::size_t buffered() const noexcept { return buffer_.size(); }

private:
    S stream_;
    std::string buffer_;
    std::size_t capacity_;
};

} // namespace muxio::io
