#pragma once

#include <memory>
#include <utility>

#include <muxio/io/backend/fd_watch.hpp>
#include <muxio/pal/handle.hpp>

namespace muxio::io {

/// A non-owning, move-only readiness watch. The caller must reset before
/// closing/reusing the native handle. allowed is fixed for the watch lifetime.
/// Windows supports sockets only (from_socket + HandleKind::socket); native
/// HANDLE readiness is operation_not_supported. No mode/subscription changes.
/// Object creation/move/wait/reset require external synchronization, but reset
/// may run on a foreign thread while an already-obtained awaiter is pending.
class FdWatch {
public:
    FdWatch() noexcept = default;
    FdWatch(pal::NativeHandle native, Interest allowed,
            pal::HandleKind kind = pal::HandleKind::native) noexcept {
        if (pal::valid_handle(native, kind))
            state_ = std::make_shared<detail::WatchState>(native, allowed, kind);
    }
    FdWatch(const FdWatch&) = delete;
    FdWatch& operator=(const FdWatch&) = delete;
    FdWatch(FdWatch&& other) noexcept : state_(std::move(other.state_)) {}
    FdWatch& operator=(FdWatch&& other) noexcept {
        if (this != &other) { reset(); state_ = std::move(other.state_); }
        return *this;
    }
    ~FdWatch() { reset(); }
    [[nodiscard]] bool valid() const noexcept { return pal::valid_handle(native_handle(), kind()); }
    [[nodiscard]] pal::NativeHandle native_handle() const noexcept {
        return state_ ? state_->handle.load(std::memory_order_acquire) : pal::invalid_handle;
    }
    [[nodiscard]] pal::HandleKind kind() const noexcept {
        return state_ ? state_->kind : pal::HandleKind::native;
    }
    [[nodiscard]] auto wait(Interest interest) const noexcept {
        return detail::WatchAwaiter{state_, interest};
    }
    void reset() noexcept {
        if (state_) state_->reset();
        state_.reset();
    }
private:
    std::shared_ptr<detail::WatchState> state_{};
};
} // namespace muxio::io
