#pragma once

namespace muxio::io {

enum class Interest : unsigned { readable = 1, writable = 2 };
enum class ReadyEvents : unsigned { readable = 1, writable = 2, error = 4, hangup = 8 };

[[nodiscard]] constexpr Interest operator|(Interest a, Interest b) noexcept {
    return static_cast<Interest>(static_cast<unsigned>(a) | static_cast<unsigned>(b));
}
[[nodiscard]] constexpr Interest operator&(Interest a, Interest b) noexcept {
    return static_cast<Interest>(static_cast<unsigned>(a) & static_cast<unsigned>(b));
}
[[nodiscard]] constexpr ReadyEvents operator|(ReadyEvents a, ReadyEvents b) noexcept {
    return static_cast<ReadyEvents>(static_cast<unsigned>(a) | static_cast<unsigned>(b));
}
[[nodiscard]] constexpr ReadyEvents operator&(ReadyEvents a, ReadyEvents b) noexcept {
    return static_cast<ReadyEvents>(static_cast<unsigned>(a) & static_cast<unsigned>(b));
}

namespace detail {
[[nodiscard]] inline bool valid_interest(unsigned mask) noexcept {
    return mask != 0 && (mask & ~3u) == 0;
}
}
} // namespace muxio::io
