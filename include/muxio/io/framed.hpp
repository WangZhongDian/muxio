#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

#include <muxio/core/error.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/codec.hpp>
#include <muxio/io/stream.hpp>

namespace muxio::io {

/// Frames a byte stream with a Codec. Reading is pull-based: `next()` decodes
/// complete frames from an internal buffer and fills it on demand, so several
/// frames arriving in one read are delivered without extra syscalls.
template <AsyncRead Stream, Codec CodecType>
class Framed {
public:
    using stream_type = Stream;
    using codec_type = CodecType;
    using value_type = typename CodecType::value_type;

    static constexpr std::size_t default_read_chunk = 4096;
    /// Upper bound on bytes buffered while waiting for a complete frame. A
    /// peer that withholds its terminator must not grow the buffer without
    /// limit.
    static constexpr std::size_t default_max_buffer = 1024 * 1024;

    explicit Framed(Stream stream, CodecType codec = CodecType{},
                    std::size_t max_buffer = default_max_buffer) noexcept(
        std::is_nothrow_move_constructible_v<Stream> &&
        std::is_nothrow_move_constructible_v<CodecType>)
        : stream_(std::move(stream)), codec_(std::move(codec)),
          max_buffer_(max_buffer == 0 ? default_max_buffer : max_buffer) {
        buffer_.reserve(std::min(default_read_chunk, max_buffer_));
    }

    Framed(const Framed&) = delete;
    Framed& operator=(const Framed&) = delete;
    Framed(Framed&&) noexcept = default;
    Framed& operator=(Framed&&) noexcept = default;

    [[nodiscard]] Stream& stream() noexcept { return stream_; }
    [[nodiscard]] const Stream& stream() const noexcept { return stream_; }
    [[nodiscard]] CodecType& codec() noexcept { return codec_; }
    [[nodiscard]] const CodecType& codec() const noexcept { return codec_; }
    [[nodiscard]] std::string_view buffered() const noexcept { return buffer_; }

    /// Next complete frame. A clean EOF returns `no_message_available`; a
    /// partial frame at EOF, a codec that reports success without consuming
    /// bytes, and exceeding the buffer bound all return `bad_message` or
    /// `message_size` and leave the reader failed rather than looping.
    [[nodiscard]] auto next() -> task<std::expected<value_type, error_code>> {
        using result_type = std::expected<value_type, error_code>;
        if (failure_) {
            co_return result_type{fail(*failure_)};
        }
        for (;;) {
            const std::size_t before = buffer_.size();
            auto decoded = codec_.decode(buffer_);
            if (!decoded) {
                failure_ = decoded.error();
                co_return result_type{fail(decoded.error())};
            }
            if (decoded->has_value()) {
                if (buffer_.size() >= before) {
                    // A codec must erase exactly one frame on success. Without
                    // this check a misbehaving codec makes next() spin forever.
                    failure_ = std::make_error_code(std::errc::bad_message);
                    co_return result_type{fail(std::errc::bad_message)};
                }
                co_return result_type{std::move(**decoded)};
            }
            if (eof_) {
                if (buffer_.empty()) {
                    co_return result_type{fail(muxio::detail::no_message_available_ec())};
                }
                failure_ = std::make_error_code(std::errc::bad_message);
                co_return result_type{fail(std::errc::bad_message)};
            }
            auto filled = co_await fill();
            if (!filled) {
                failure_ = filled.error();
                co_return result_type{fail(filled.error())};
            }
            if (*filled == 0) {
                eof_ = true;
                if (buffer_.empty()) {
                    co_return result_type{fail(muxio::detail::no_message_available_ec())};
                }
                failure_ = std::make_error_code(std::errc::bad_message);
                co_return result_type{fail(std::errc::bad_message)};
            }
            if (buffer_.size() > max_buffer_) {
                failure_ = std::make_error_code(std::errc::message_size);
                co_return result_type{fail(std::errc::message_size)};
            }
        }
    }

    /// Encode one value and write the whole frame. The value is taken by value
    /// because this is a lazy coroutine: a reference parameter would outlive
    /// the caller's temporary before the first poll.
    [[nodiscard]] auto send(value_type value) -> task<status<error_code>>
        requires AsyncWrite<Stream>
    {
        using result_type = status<error_code>;
        std::string encoded;
        auto encoded_status = codec_.encode(value, encoded);
        if (!encoded_status) {
            co_return result_type{fail(encoded_status.error())};
        }
        std::size_t sent = 0;
        while (sent < encoded.size()) {
            auto written =
                co_await stream_.write(encoded.data() + sent, encoded.size() - sent);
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

    /// Release the stream, discarding bytes still buffered by the codec.
    [[nodiscard]] Stream into_inner() noexcept { return std::move(stream_); }

private:
    [[nodiscard]] auto fill() -> task<expected<std::size_t, error_code>> {
        using result_type = expected<std::size_t, error_code>;
        std::array<char, default_read_chunk> chunk{};
        auto read_result = co_await stream_.read(chunk.data(), chunk.size());
        if (!read_result) {
            co_return result_type{fail(read_result.error())};
        }
        if (*read_result != 0) {
            buffer_.append(chunk.data(), *read_result);
        }
        co_return result_type{*read_result};
    }

    Stream stream_;
    CodecType codec_;
    std::string buffer_{};
    std::size_t max_buffer_ = default_max_buffer;
    bool eof_ = false;
    std::optional<error_code> failure_{};
};

} // namespace muxio::io
