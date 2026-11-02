#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

#include <muxio/core/error.hpp>

namespace muxio::io::net {

/// Numeric IPv4 endpoint. Parsing is platform-independent and allocation-free.
/// Hostname resolution and IPv6 are deliberately outside the M2 contract.
class Endpoint {
public:
    constexpr Endpoint() noexcept = default;

    constexpr Endpoint(std::array<std::uint8_t, 4> address, std::uint16_t port) noexcept
        : address_(address), port_(port) {}

    [[nodiscard]] static constexpr auto loopback(std::uint16_t port) noexcept -> Endpoint {
        return Endpoint{{127, 0, 0, 1}, port};
    }

    [[nodiscard]] static constexpr auto parse(std::string_view text) noexcept
        -> expected<Endpoint, error_code> {
        const std::size_t colon = text.rfind(':');
        if (colon == std::string_view::npos || colon == 0 || colon + 1 == text.size()) {
            return fail(std::errc::invalid_argument);
        }
        const auto port = parse_number(text.substr(colon + 1), 65'535);
        if (!port) {
            return fail(port.error());
        }

        std::array<std::uint8_t, 4> address{};
        std::size_t begin = 0;
        for (std::size_t i = 0; i < address.size(); ++i) {
            const std::size_t end = text.find('.', begin);
            const std::size_t part_end = i + 1 == address.size() ? colon : end;
            if (part_end == std::string_view::npos || part_end > colon) {
                return fail(std::errc::invalid_argument);
            }
            const auto octet = parse_number(text.substr(begin, part_end - begin), 255);
            if (!octet) {
                return fail(octet.error());
            }
            address[i] = static_cast<std::uint8_t>(*octet);
            begin = part_end + 1;
        }
        return Endpoint{address, static_cast<std::uint16_t>(*port)};
    }

    [[nodiscard]] constexpr auto address() const noexcept
        -> const std::array<std::uint8_t, 4>& {
        return address_;
    }

    [[nodiscard]] constexpr std::uint16_t port() const noexcept { return port_; }

private:
    [[nodiscard]] static constexpr auto parse_number(std::string_view text,
                                                     std::uint32_t maximum) noexcept
        -> expected<std::uint32_t, error_code> {
        if (text.empty()) {
            return fail(std::errc::invalid_argument);
        }
        std::uint32_t value = 0;
        for (const char c : text) {
            if (c < '0' || c > '9') {
                return fail(std::errc::invalid_argument);
            }
            value = value * 10 + static_cast<std::uint32_t>(c - '0');
            if (value > maximum) {
                return fail(std::errc::invalid_argument);
            }
        }
        return value;
    }

    std::array<std::uint8_t, 4> address_{};
    std::uint16_t port_ = 0;
};

} // namespace muxio::io::net
