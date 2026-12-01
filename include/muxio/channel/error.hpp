#pragma once

#include <system_error>

namespace muxio {

enum class channel_errc {
    closed = 1,
    lagged = 2,
};

namespace detail {

class ChannelErrorCategory final : public std::error_category {
public:
    [[nodiscard]] const char* name() const noexcept override {
        return "muxio.channel";
    }

    [[nodiscard]] std::string message(int condition) const override {
        switch (static_cast<channel_errc>(condition)) {
        case channel_errc::closed:
            return "channel closed";
        case channel_errc::lagged:
            return "receiver lagged behind broadcast channel";
        }
        return "unknown channel error";
    }
};

[[nodiscard]] inline const std::error_category& channel_category() noexcept {
    static ChannelErrorCategory category;
    return category;
}

} // namespace detail

[[nodiscard]] inline std::error_code make_error_code(channel_errc e) noexcept {
    return {static_cast<int>(e), detail::channel_category()};
}

} // namespace muxio

template <>
struct std::is_error_code_enum<muxio::channel_errc> : true_type {};
