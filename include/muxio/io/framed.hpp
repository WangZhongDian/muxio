#pragma once

#include <array>
#include <cstddef>
#include <expected>
#include <string>
#include <string_view>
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

    explicit Framed(Stream stream, CodecType codec = CodecType{}) noexcept(
        std::is_nothrow_move_constructible_v<Stream> &&
        std::is_nothrow_move_constructible_v<CodecType>)
        : stream_(std::move(stream)), codec_(std::move(codec)) {
        buffer_.reserve(default_read_chunk);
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

    /// Next complete frame, `no_message_available` on EOF, or a codec error.
    [[nodiscard]] auto next() -> task<std::expected<value_type, error_code>> {
        using result_type = std::expected<value_type, error_code>;
        for (;;) {
            auto decoded = codec_.decode(buffer_);
            if (!decoded) {
                co_return result_type{fail(decoded.error())};
            }
            if (decoded->has_value()) {
                co_return result_type{std::move(**decoded)};
            }
            auto filled = co_await fill();
            if (!filled) {
                co_return result_type{fail(filled.error())};
            }
        }
    }

    /// Encode one value and write the whole frame. Available when the
    /// underlying stream is writable.
    [[nodiscard]] auto send(const value_type& value) -> task<status<error_code>>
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
    [[nodiscard]] auto fill() -> task<status<error_code>> {
        using result_type = status<error_code>;
        std::array<char, default_read_chunk> chunk{};
        auto read_result = co_await stream_.read(chunk.data(), chunk.size());
        if (!read_result) {
            co_return result_type{fail(read_result.error())};
        }
        if (*read_result == 0) {
            co_return result_type{fail(std::errc::no_message_available)};
        }
        buffer_.append(chunk.data(), *read_result);
        co_return result_type{};
    }

    Stream stream_;
    CodecType codec_;
    std::string buffer_{};
};

} // namespace muxio::io
