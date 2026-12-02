#pragma once

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <expected>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

#if !defined(_WIN32)
#  include <netdb.h>
#endif

#include <muxio/core/error.hpp>
#include <muxio/coro/join_set.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/io/net/endpoint.hpp>
#include <muxio/io/net/tcp.hpp>
#include <muxio/pal/socket.hpp>
#include <muxio/runtime/blocking_pool.hpp>

namespace muxio::io::net {

/// Name-resolution failures. Kept distinct from `std::errc` because `getaddrinfo`
/// exposes richer failure classes than the generic POSIX errno set.
enum class resolve_errc {
    host_not_found = 1,
    temporary_failure = 2,
    service_not_found = 3,
};

} // namespace muxio::io::net

namespace std {

template <>
struct is_error_code_enum<muxio::io::net::resolve_errc> : true_type {};

} // namespace std

namespace muxio::io::net {

namespace detail {

class ResolveCategory final : public std::error_category {
public:
    [[nodiscard]] const char* name() const noexcept override { return "muxio.resolve"; }

    [[nodiscard]] std::string message(int condition) const override {
        switch (static_cast<resolve_errc>(condition)) {
        case resolve_errc::host_not_found:
            return "host not found";
        case resolve_errc::temporary_failure:
            return "temporary name-resolution failure";
        case resolve_errc::service_not_found:
            return "service not found";
        }
        return "unknown name-resolution error";
    }
};

[[nodiscard]] inline auto resolve_category() noexcept -> const std::error_category& {
    static const ResolveCategory category{};
    return category;
}

} // namespace detail

[[nodiscard]] inline auto make_error_code(resolve_errc error) noexcept -> error_code {
    return error_code{static_cast<int>(error), detail::resolve_category()};
}

struct HostPort {
    std::string host;
    std::uint16_t port = 0;
};

/// Split `host:port`, `1.2.3.4:port` or `[::1]:port`. Host names remain
/// unresolved; `resolve` performs the blocking lookup.
[[nodiscard]] inline auto parse_host_port(std::string_view text) noexcept
    -> expected<HostPort, error_code> {
    if (text.empty()) {
        return fail(std::errc::invalid_argument);
    }
    if (text.front() == '[') {
        const std::size_t close = text.find(']');
        if (close == std::string_view::npos || close + 1 >= text.size() ||
            text[close + 1] != ':') {
            return fail(std::errc::invalid_argument);
        }
        const auto port = detail::parse_number(text.substr(close + 2), 65'535);
        if (!port) {
            return fail(port.error());
        }
        return HostPort{std::string{text.substr(1, close - 1)},
                        static_cast<std::uint16_t>(*port)};
    }
    const std::size_t colon = text.rfind(':');
    if (colon == std::string_view::npos || colon == 0 || colon + 1 == text.size()) {
        return fail(std::errc::invalid_argument);
    }
    const auto port = detail::parse_number(text.substr(colon + 1), 65'535);
    if (!port) {
        return fail(port.error());
    }
    return HostPort{std::string{text.substr(0, colon)},
                    static_cast<std::uint16_t>(*port)};
}

namespace detail {

[[nodiscard]] inline auto resolve_error(int code) noexcept -> error_code {
    switch (code) {
    case EAI_AGAIN:
        return make_error_code(resolve_errc::temporary_failure);
    case EAI_BADFLAGS:
        return std::make_error_code(std::errc::invalid_argument);
    case EAI_SERVICE:
        return make_error_code(resolve_errc::service_not_found);
    case EAI_FAMILY:
        return std::make_error_code(std::errc::address_family_not_supported);
    case EAI_MEMORY:
        return std::make_error_code(std::errc::not_enough_memory);
#ifdef EAI_SYSTEM
    case EAI_SYSTEM:
        return pal::last_error();
#endif
    case EAI_NONAME:
#if defined(EAI_NODATA) && (!defined(EAI_NONAME) || EAI_NODATA != EAI_NONAME)
    case EAI_NODATA:
#endif
    default:
        return make_error_code(resolve_errc::host_not_found);
    }
}

/// Blocking resolver body. It runs inside the runtime's blocking pool; all
/// returned endpoints are concrete IP addresses ready for connect().
[[nodiscard]] inline auto resolve_sync(std::string host, std::uint16_t port)
    -> expected<std::vector<Endpoint>, error_code> {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;
    const std::string service = std::to_string(port);
    addrinfo* head = nullptr;
    const int code = ::getaddrinfo(host.c_str(), service.c_str(), &hints, &head);
    if (code != 0) {
        return fail(resolve_error(code));
    }
    std::vector<Endpoint> endpoints;
    for (const addrinfo* entry = head; entry != nullptr; entry = entry->ai_next) {
        auto endpoint = pal::from_native(entry->ai_addr,
                                         static_cast<socklen_t>(entry->ai_addrlen));
        if (!endpoint) {
            continue;
        }
        bool duplicate = false;
        for (const auto& existing : endpoints) {
            if (existing == *endpoint) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) {
            endpoints.push_back(std::move(*endpoint));
        }
    }
    ::freeaddrinfo(head);
    if (endpoints.empty()) {
        return fail(make_error_code(resolve_errc::host_not_found));
    }
    return endpoints;
}

} // namespace detail

/// Resolve a hostname to concrete IP endpoints. The blocking `getaddrinfo`
/// call is isolated on the runtime's blocking pool; the coroutine resumes on a
/// scheduler worker when the job completes.
[[nodiscard]] inline auto resolve(std::string host, std::uint16_t port)
    -> task<std::expected<std::vector<Endpoint>, error_code>> {
    using result_type = std::expected<std::vector<Endpoint>, error_code>;
    auto submitted = spawn_blocking(
        [host = std::move(host), port]() { return detail::resolve_sync(host, port); });
    if (!submitted) {
        co_return result_type{fail(submitted.error())};
    }
    auto resolved = co_await std::move(*submitted);
    if (!resolved) {
        co_return result_type{fail(resolved.error())};
    }
    co_return std::move(*resolved);
}

namespace detail {

/// Race all resolved addresses. A failure only removes that candidate; the
/// first successful stream wins, and the remaining attempts are cancelled and
/// drained before the winning stream escapes.
[[nodiscard]] inline auto race_connect(std::vector<Endpoint> endpoints)
    -> task<std::expected<TcpStream, error_code>> {
    using result_type = std::expected<TcpStream, error_code>;
    JoinSet<std::expected<TcpStream, error_code>> attempts;
    error_code last_error = make_error_code(resolve_errc::host_not_found);
    for (const auto& endpoint : endpoints) {
        auto admitted = attempts.spawn(connect(endpoint));
        if (!admitted) {
            last_error = admitted.error();
        }
    }
    for (;;) {
        auto next = co_await attempts.join_next();
        if (!next) {
            if (next.error() ==
                std::make_error_code(std::errc::state_not_recoverable)) {
                break;
            }
            co_return result_type{fail(next.error())};
        }
        // JoinSet<T>::join_next() yields expected<expected<T, error>, error>.
        // Here T is itself an expected, so one extra layer names the child's
        // own result before the connection outcome.
        auto& child = *next;
        if (!child) {
            last_error = child.error();
            continue;
        }
        auto& outcome = *child;
        if (outcome.has_value()) {
            TcpStream stream = std::move(*outcome);
            auto cancellation = co_await cancellation_point();
            if (!cancellation) {
                co_return result_type{fail(cancellation.error())};
            }
            auto stopped = co_await attempts.shutdown();
            if (!stopped) {
                co_return result_type{fail(stopped.error())};
            }
            co_return result_type{std::move(stream)};
        }
        last_error = outcome.error();
    }
    co_return result_type{fail(last_error)};
}

} // namespace detail

/// Connect to `host:port`. Host names are resolved through the blocking pool and
/// all returned addresses race, which covers IPv4-only, IPv6-only and dual-stack
/// destinations without an a-priori family choice.
[[nodiscard]] inline auto connect(std::string_view host, std::uint16_t port)
    -> task<std::expected<TcpStream, error_code>> {
    using result_type = std::expected<TcpStream, error_code>;
    auto resolved = co_await resolve(std::string{host}, port);
    if (!resolved) {
        co_return result_type{fail(resolved.error())};
    }
    if (resolved->size() == 1) {
        co_return co_await connect((*resolved)[0]);
    }
    co_return co_await detail::race_connect(std::move(*resolved));
}

/// Parse and connect an endpoint string. Numeric IPv4 and bracketed IPv6 take
/// the direct path; host names are resolved through the blocking pool and race
/// every returned address.
[[nodiscard]] inline auto connect(std::string_view address)
    -> task<std::expected<TcpStream, error_code>> {
    using result_type = std::expected<TcpStream, error_code>;
    if (auto numeric = Endpoint::parse(address); numeric) {
        co_return co_await connect(*numeric);
    }
    auto parsed = parse_host_port(address);
    if (!parsed) {
        co_return result_type{fail(parsed.error())};
    }
    co_return co_await connect(parsed->host, parsed->port);
}

} // namespace muxio::io::net
