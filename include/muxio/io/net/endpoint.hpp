#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include <muxio/core/error.hpp>

namespace muxio::io::net {

enum class AddressFamily : std::uint8_t {
    ipv4,
    ipv6,
    unix,
};

namespace detail {

[[nodiscard]] constexpr auto parse_number(std::string_view text, std::uint32_t maximum) noexcept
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

[[nodiscard]] constexpr auto parse_ipv4_literal(std::string_view text) noexcept
    -> expected<std::array<std::uint8_t, 4>, error_code> {
    std::array<std::uint8_t, 4> address{};
    std::size_t begin = 0;
    for (std::size_t i = 0; i < address.size(); ++i) {
        const std::size_t end = text.find('.', begin);
        if ((i + 1 == address.size()) != (end == std::string_view::npos)) {
            return fail(std::errc::invalid_argument);
        }
        const std::size_t part_end = end == std::string_view::npos ? text.size() : end;
        if (part_end <= begin) {
            return fail(std::errc::invalid_argument);
        }
        const auto octet = parse_number(text.substr(begin, part_end - begin), 255);
        if (!octet) {
            return fail(octet.error());
        }
        address[i] = static_cast<std::uint8_t>(*octet);
        begin = part_end + 1;
    }
    return address;
}

[[nodiscard]] constexpr auto hex_value(char c) noexcept -> int {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
    }
    return -1;
}

} // namespace detail

/// Numeric IPv4 endpoint. Parsing is allocation-free and usable in constant
/// expressions, which keeps compile-time configuration honest.
class Ipv4Endpoint {
public:
    constexpr Ipv4Endpoint() noexcept = default;

    constexpr Ipv4Endpoint(std::array<std::uint8_t, 4> address, std::uint16_t port) noexcept
        : address_(address), port_(port) {}

    [[nodiscard]] static constexpr auto loopback(std::uint16_t port) noexcept -> Ipv4Endpoint {
        return Ipv4Endpoint{{127, 0, 0, 1}, port};
    }

    [[nodiscard]] static constexpr auto any(std::uint16_t port) noexcept -> Ipv4Endpoint {
        return Ipv4Endpoint{{0, 0, 0, 0}, port};
    }

    [[nodiscard]] static constexpr auto parse(std::string_view text) noexcept
        -> expected<Ipv4Endpoint, error_code> {
        const std::size_t colon = text.rfind(':');
        if (colon == std::string_view::npos || colon == 0 || colon + 1 == text.size()) {
            return fail(std::errc::invalid_argument);
        }
        const auto port = detail::parse_number(text.substr(colon + 1), 65'535);
        if (!port) {
            return fail(port.error());
        }
        const auto address = detail::parse_ipv4_literal(text.substr(0, colon));
        if (!address) {
            return fail(address.error());
        }
        return Ipv4Endpoint{*address, static_cast<std::uint16_t>(*port)};
    }

    [[nodiscard]] constexpr auto address() const noexcept
        -> const std::array<std::uint8_t, 4>& {
        return address_;
    }

    [[nodiscard]] constexpr std::uint16_t port() const noexcept { return port_; }

    [[nodiscard]] std::string to_string() const {
        std::string out;
        out.reserve(21);
        for (std::size_t i = 0; i < address_.size(); ++i) {
            if (i != 0) {
                out.push_back('.');
            }
            out += std::to_string(address_[i]);
        }
        out.push_back(':');
        out += std::to_string(port_);
        return out;
    }

    friend constexpr bool operator==(const Ipv4Endpoint&, const Ipv4Endpoint&) noexcept = default;

private:
    std::array<std::uint8_t, 4> address_{};
    std::uint16_t port_ = 0;
};

/// Numeric IPv6 endpoint. The literal parser accepts RFC 4291 `::` compression,
/// an embedded IPv4 tail and a numeric `%scope` suffix. Presentation strings use
/// brackets around the address so the port stays unambiguous.
class Ipv6Endpoint {
public:
    constexpr Ipv6Endpoint() noexcept = default;

    constexpr Ipv6Endpoint(std::array<std::uint8_t, 16> address, std::uint16_t port,
                           std::uint32_t scope_id = 0) noexcept
        : address_(address), port_(port), scope_id_(scope_id) {}

    [[nodiscard]] static constexpr auto loopback(std::uint16_t port) noexcept -> Ipv6Endpoint {
        std::array<std::uint8_t, 16> address{};
        address[15] = 1;
        return Ipv6Endpoint{address, port};
    }

    [[nodiscard]] static constexpr auto any(std::uint16_t port) noexcept -> Ipv6Endpoint {
        return Ipv6Endpoint{{}, port};
    }

    [[nodiscard]] static auto parse(std::string_view text) noexcept
        -> expected<Ipv6Endpoint, error_code> {
        if (text.size() < 2 || text.front() != '[') {
            return fail(std::errc::invalid_argument);
        }
        const std::size_t close = text.find(']');
        if (close == std::string_view::npos) {
            return fail(std::errc::invalid_argument);
        }
        if (close + 1 >= text.size() || text[close + 1] != ':' ||
            close + 2 >= text.size()) {
            return fail(std::errc::invalid_argument);
        }
        const auto parsed_port = detail::parse_number(text.substr(close + 2), 65'535);
        if (!parsed_port) {
            return fail(parsed_port.error());
        }
        const auto port = static_cast<std::uint16_t>(*parsed_port);

        std::string_view literal = text.substr(1, close - 1);
        std::uint32_t scope_id = 0;
        if (const std::size_t percent = literal.rfind('%');
            percent != std::string_view::npos) {
            const auto parsed_scope =
                detail::parse_number(literal.substr(percent + 1), 0xFFFF'FFFFU);
            if (!parsed_scope || percent == 0) {
                return fail(std::errc::invalid_argument);
            }
            scope_id = *parsed_scope;
            literal = literal.substr(0, percent);
        }

        auto address = parse_literal(literal);
        if (!address) {
            return fail(address.error());
        }
        return Ipv6Endpoint{*address, port, scope_id};
    }

    [[nodiscard]] constexpr auto address() const noexcept
        -> const std::array<std::uint8_t, 16>& {
        return address_;
    }

    [[nodiscard]] constexpr std::uint16_t port() const noexcept { return port_; }
    [[nodiscard]] constexpr std::uint32_t scope_id() const noexcept { return scope_id_; }

    [[nodiscard]] std::string to_string() const {
        std::array<std::uint16_t, 8> groups{};
        for (std::size_t i = 0; i < groups.size(); ++i) {
            groups[i] = static_cast<std::uint16_t>(
                (static_cast<std::uint16_t>(address_[i * 2]) << 8U) |
                static_cast<std::uint16_t>(address_[i * 2 + 1]));
        }

        std::size_t best_begin = groups.size();
        std::size_t best_length = 0;
        for (std::size_t i = 0; i < groups.size();) {
            if (groups[i] != 0) {
                ++i;
                continue;
            }
            std::size_t end = i;
            while (end < groups.size() && groups[end] == 0) {
                ++end;
            }
            if (end - i > best_length) {
                best_begin = i;
                best_length = end - i;
            }
            i = end;
        }

        std::string out = "[";
        for (std::size_t i = 0; i < groups.size(); ++i) {
            if (i == best_begin) {
                out += "::";
                i += best_length - 1;
                continue;
            }
            if (i != 0 && i != best_begin + best_length) {
                out.push_back(':');
            }
            out += hex_group(groups[i]);
        }
        if (best_begin == 0 && best_length == groups.size()) {
            out = "[::";
        }
        if (scope_id_ != 0) {
            out += '%';
            out += std::to_string(scope_id_);
        }
        out.push_back(']');
        out.push_back(':');
        out += std::to_string(port_);
        return out;
    }

    friend constexpr bool operator==(const Ipv6Endpoint&, const Ipv6Endpoint&) noexcept = default;

private:
    [[nodiscard]] static std::string hex_group(std::uint16_t value) {
        static constexpr char digits[] = "0123456789abcdef";
        std::string out;
        bool started = false;
        for (int shift = 12; shift >= 0; shift -= 4) {
            const auto digit = static_cast<unsigned>((value >> shift) & 0xFU);
            if (digit != 0 || started || shift == 0) {
                out.push_back(digits[digit]);
                started = true;
            }
        }
        return out;
    }

    [[nodiscard]] static auto parse_groups(std::string_view text)
        -> expected<std::pair<std::array<std::uint16_t, 8>, std::size_t>, error_code> {
        std::array<std::uint16_t, 8> groups{};
        std::size_t count = 0;
        if (text.empty()) {
            return std::pair{groups, count};
        }
        std::size_t begin = 0;
        for (;;) {
            const std::size_t colon = text.find(':', begin);
            const std::size_t end = colon == std::string_view::npos ? text.size() : colon;
            const std::string_view token = text.substr(begin, end - begin);
            if (token.empty()) {
                return fail(std::errc::invalid_argument);
            }
            if (token.find('.') != std::string_view::npos) {
                auto v4 = detail::parse_ipv4_literal(token);
                if (!v4) {
                    return fail(v4.error());
                }
                if (count + 2 > groups.size()) {
                    return fail(std::errc::invalid_argument);
                }
                groups[count++] = static_cast<std::uint16_t>(
                    (static_cast<std::uint16_t>((*v4)[0]) << 8U) | (*v4)[1]);
                groups[count++] = static_cast<std::uint16_t>(
                    (static_cast<std::uint16_t>((*v4)[2]) << 8U) | (*v4)[3]);
                if (colon != std::string_view::npos) {
                    return fail(std::errc::invalid_argument);
                }
                return std::pair{groups, count};
            }
            if (token.size() > 4) {
                return fail(std::errc::invalid_argument);
            }
            std::uint16_t value = 0;
            for (const char c : token) {
                const int digit = detail::hex_value(c);
                if (digit < 0) {
                    return fail(std::errc::invalid_argument);
                }
                value = static_cast<std::uint16_t>((value << 4U) | static_cast<unsigned>(digit));
            }
            if (count == groups.size()) {
                return fail(std::errc::invalid_argument);
            }
            groups[count++] = value;
            if (colon == std::string_view::npos) {
                return std::pair{groups, count};
            }
            begin = colon + 1;
        }
    }

    [[nodiscard]] static auto parse_literal(std::string_view literal) noexcept
        -> expected<std::array<std::uint8_t, 16>, error_code> {
        if (literal.empty()) {
            return fail(std::errc::invalid_argument);
        }
        const std::size_t compression = literal.find("::");
        if (compression != std::string_view::npos &&
            literal.find("::", compression + 1) != std::string_view::npos) {
            return fail(std::errc::invalid_argument);
        }

        auto left = parse_groups(literal.substr(0, compression));
        if (!left) {
            return fail(left.error());
        }
        auto right = compression == std::string_view::npos
                         ? expected<std::pair<std::array<std::uint16_t, 8>, std::size_t>, error_code>{
                               std::pair<std::array<std::uint16_t, 8>, std::size_t>{{}, 0}}
                         : parse_groups(literal.substr(compression + 2));
        if (!right) {
            return fail(right.error());
        }

        const std::size_t left_count = left->second;
        const std::size_t right_count = right->second;
        std::array<std::uint16_t, 8> groups{};
        if (compression == std::string_view::npos) {
            if (left_count != groups.size()) {
                return fail(std::errc::invalid_argument);
            }
            groups = left->first;
        } else if (left_count + right_count >= groups.size()) {
            return fail(std::errc::invalid_argument);
        } else {
            for (std::size_t i = 0; i < left_count; ++i) {
                groups[i] = left->first[i];
            }
            for (std::size_t i = 0; i < right_count; ++i) {
                groups[groups.size() - right_count + i] = right->first[i];
            }
        }

        std::array<std::uint8_t, 16> address{};
        for (std::size_t i = 0; i < groups.size(); ++i) {
            address[i * 2] = static_cast<std::uint8_t>(groups[i] >> 8U);
            address[i * 2 + 1] = static_cast<std::uint8_t>(groups[i] & 0xFFU);
        }
        return address;
    }

    std::array<std::uint8_t, 16> address_{};
    std::uint16_t port_ = 0;
    std::uint32_t scope_id_ = 0;
};

/// Filesystem or Linux abstract-namespace Unix domain endpoint. An abstract
/// name is written with a leading `@` and stored without it.
class UnixEndpoint {
public:
    UnixEndpoint() = default;

    explicit UnixEndpoint(std::string path, bool abstract = false)
        : path_(std::move(path)), abstract_(abstract) {}

    [[nodiscard]] static auto parse(std::string_view text) -> expected<UnixEndpoint, error_code> {
        if (text.empty() || text.find('\0') != std::string_view::npos) {
            return fail(std::errc::invalid_argument);
        }
        if (text.front() == '@') {
            if (text.size() == 1) {
                return fail(std::errc::invalid_argument);
            }
            return UnixEndpoint{std::string{text.substr(1)}, true};
        }
        if (text.front() != '/') {
            return fail(std::errc::invalid_argument);
        }
        return UnixEndpoint{std::string{text}, false};
    }

    [[nodiscard]] const std::string& path() const noexcept { return path_; }
    [[nodiscard]] bool is_abstract() const noexcept { return abstract_; }

    [[nodiscard]] std::string to_string() const {
        return abstract_ ? "@" + path_ : path_;
    }

    friend bool operator==(const UnixEndpoint&, const UnixEndpoint&) noexcept = default;

private:
    std::string path_{};
    bool abstract_ = false;
};

/// Sum type accepted by the socket APIs. IPv4 is the variant's default so a
/// value-initialized endpoint is a valid wildcard address.
class Endpoint {
public:
    constexpr Endpoint() noexcept = default;
    constexpr Endpoint(Ipv4Endpoint endpoint) noexcept : value_(endpoint) {}
    constexpr Endpoint(Ipv6Endpoint endpoint) noexcept : value_(endpoint) {}
    explicit Endpoint(UnixEndpoint endpoint) noexcept : value_(std::move(endpoint)) {}

    [[nodiscard]] static auto parse(std::string_view text) noexcept
        -> expected<Endpoint, error_code> {
        if (text.empty()) {
            return fail(std::errc::invalid_argument);
        }
        switch (text.front()) {
        case '[': {
            auto parsed = Ipv6Endpoint::parse(text);
            if (!parsed) {
                return fail(parsed.error());
            }
            return Endpoint{*parsed};
        }
        case '/':
        case '@': {
            auto parsed = UnixEndpoint::parse(text);
            if (!parsed) {
                return fail(parsed.error());
            }
            return Endpoint{std::move(*parsed)};
        }
        default: {
            auto parsed = Ipv4Endpoint::parse(text);
            if (!parsed) {
                return fail(parsed.error());
            }
            return Endpoint{*parsed};
        }
        }
    }

    [[nodiscard]] static constexpr auto loopback(std::uint16_t port) noexcept -> Endpoint {
        return Endpoint{Ipv4Endpoint::loopback(port)};
    }
    [[nodiscard]] static constexpr auto any(std::uint16_t port) noexcept -> Endpoint {
        return Endpoint{Ipv4Endpoint::any(port)};
    }

    [[nodiscard]] AddressFamily family() const noexcept {
        switch (value_.index()) {
        case 0:
            return AddressFamily::ipv4;
        case 1:
            return AddressFamily::ipv6;
        default:
            return AddressFamily::unix;
        }
    }

    [[nodiscard]] bool is_ipv4() const noexcept { return value_.index() == 0; }
    [[nodiscard]] bool is_ipv6() const noexcept { return value_.index() == 1; }
    [[nodiscard]] bool is_unix() const noexcept { return value_.index() == 2; }

    [[nodiscard]] const Ipv4Endpoint* as_ipv4() const noexcept {
        return std::get_if<Ipv4Endpoint>(&value_);
    }
    [[nodiscard]] const Ipv6Endpoint* as_ipv6() const noexcept {
        return std::get_if<Ipv6Endpoint>(&value_);
    }
    [[nodiscard]] const UnixEndpoint* as_unix() const noexcept {
        return std::get_if<UnixEndpoint>(&value_);
    }

    /// Port of an IP endpoint; Unix endpoints have no port and report zero.
    [[nodiscard]] std::uint16_t port() const noexcept {
        if (const auto* v4 = as_ipv4(); v4 != nullptr) {
            return v4->port();
        }
        if (const auto* v6 = as_ipv6(); v6 != nullptr) {
            return v6->port();
        }
        return 0;
    }

    [[nodiscard]] std::string to_string() const {
        return std::visit([](const auto& endpoint) { return endpoint.to_string(); }, value_);
    }

    friend bool operator==(const Endpoint&, const Endpoint&) noexcept = default;

private:
    std::variant<Ipv4Endpoint, Ipv6Endpoint, UnixEndpoint> value_{};
};

} // namespace muxio::io::net
