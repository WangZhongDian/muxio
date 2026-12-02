#pragma once

#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>

namespace muxio::io {

/// Newline-delimited UTF-8 text. A trailing `\r` is stripped, so both LF and
/// CRLF peers are accepted; `encode` always emits LF.
class LinesCodec {
public:
    using value_type = std::string;

    explicit LinesCodec(std::size_t max_length = 64 * 1024) noexcept
        : max_length_(max_length == 0 ? 1 : max_length) {}

    [[nodiscard]] auto decode(std::string& buffer) const
        -> expected<std::optional<value_type>, error_code> {
        const std::size_t newline = buffer.find('\n');
        if (newline == std::string::npos) {
            if (buffer.size() > max_length_) {
                return fail(std::errc::message_size);
            }
            return std::optional<value_type>{};
        }
        if (newline + 1 > max_length_) {
            return fail(std::errc::message_size);
        }
        std::string line = buffer.substr(0, newline);
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        buffer.erase(0, newline + 1);
        return std::optional<value_type>{std::move(line)};
    }

    [[nodiscard]] auto encode(const value_type& line, std::string& out) const
        -> status<error_code> {
        if (line.size() + 1 > max_length_) {
            return fail(std::errc::message_size);
        }
        out.append(line);
        out.push_back('\n');
        return {};
    }

    [[nodiscard]] std::size_t max_length() const noexcept { return max_length_; }

private:
    std::size_t max_length_;
};

/// Big-endian 32-bit length prefix followed by the payload. Frames larger than
/// `max_frame_length` are rejected before they are buffered further.
class LengthDelimitedCodec {
public:
    using value_type = std::string;
    static constexpr std::size_t header_size = 4;

    explicit LengthDelimitedCodec(
        std::size_t max_frame_length = 8 * 1024 * 1024) noexcept
        : max_frame_length_(max_frame_length) {}

    [[nodiscard]] auto decode(std::string& buffer) const
        -> expected<std::optional<value_type>, error_code> {
        if (buffer.size() < header_size) {
            return std::optional<value_type>{};
        }
        const auto* bytes = reinterpret_cast<const unsigned char*>(buffer.data());
        const std::uint32_t length = (static_cast<std::uint32_t>(bytes[0]) << 24U) |
                                     (static_cast<std::uint32_t>(bytes[1]) << 16U) |
                                     (static_cast<std::uint32_t>(bytes[2]) << 8U) |
                                     static_cast<std::uint32_t>(bytes[3]);
        if (length > max_frame_length_) {
            return fail(std::errc::message_size);
        }
        const std::size_t frame_size = header_size + static_cast<std::size_t>(length);
        if (buffer.size() < frame_size) {
            return std::optional<value_type>{};
        }
        std::string payload = buffer.substr(header_size, length);
        buffer.erase(0, frame_size);
        return std::optional<value_type>{std::move(payload)};
    }

    [[nodiscard]] auto encode(const value_type& payload, std::string& out) const
        -> status<error_code> {
        if (payload.size() > max_frame_length_ ||
            payload.size() > 0xFFFF'FFFFU) {
            return fail(std::errc::message_size);
        }
        const auto length = static_cast<std::uint32_t>(payload.size());
        out.push_back(static_cast<char>((length >> 24U) & 0xFFU));
        out.push_back(static_cast<char>((length >> 16U) & 0xFFU));
        out.push_back(static_cast<char>((length >> 8U) & 0xFFU));
        out.push_back(static_cast<char>(length & 0xFFU));
        out.append(payload);
        return {};
    }

    [[nodiscard]] std::size_t max_frame_length() const noexcept {
        return max_frame_length_;
    }

private:
    std::size_t max_frame_length_;
};

} // namespace muxio::io
