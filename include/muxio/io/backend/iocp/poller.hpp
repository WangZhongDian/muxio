#pragma once

#if defined(_WIN32)
#include <atomic>
#include <climits>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

#include <muxio/core/waker.hpp>
#include <muxio/io/backend/iocp/readiness.hpp>
#include <muxio/pal/thread.hpp>

namespace muxio::io::detail {

struct WatchRequest {
    WatchRequest* next = nullptr;
    WatchRequest* previous = nullptr;
    pal::NativeSocket socket = pal::invalid_socket;
    unsigned mask = 0;
    Waker waker{};
    error_code error{};
    std::atomic<bool> done{true};
    bool active = false;
};

/// One lazy, documented WSAPoll consumer per Runtime. It neither associates
/// borrowed sockets with IOCP nor changes their mode/event subscriptions.
class WatchPoller {
public:
    WatchPoller() noexcept = default;
    WatchPoller(const WatchPoller&) = delete;
    WatchPoller& operator=(const WatchPoller&) = delete;
    ~WatchPoller() { stop(); }

    /// Cold registration reserves snapshot space; pending waits never allocate.
    [[nodiscard]] status<error_code> reserve() noexcept {
        Mutation mutation{*this};
        if (stopped_) return fail(std::errc::operation_not_permitted);
        if (failure_) return fail(failure_);
        if (auto opened = open_control(); !opened) return opened;
        if (reserved_ + 2 > capacity_) {
            const auto capacity = capacity_ == 0 ? 8 : capacity_ * 2;
            if (capacity > ULONG_MAX) return fail(std::errc::value_too_large);
            descriptors_ = std::make_unique<WSAPOLLFD[]>(capacity);
            requests_ = std::make_unique<WatchRequest*[]>(capacity);
            capacity_ = capacity;
        }
        ++reserved_;
        return {};
    }

    void unreserve() noexcept {
        Mutation mutation{*this};
        if (reserved_ != 0) --reserved_;
    }

    [[nodiscard]] status<error_code> submit(WatchRequest& request,
        pal::NativeHandle native, unsigned mask, Waker waker) noexcept {
        Mutation mutation{*this};
        if (failure_) return fail(failure_);
        if (stopped_) return fail(std::errc::operation_not_permitted);
        if (request.active || !request.done.load(std::memory_order_acquire))
            muxio::detail::fatal("borrowed poll request reused before retirement");
        if (!thread_.joinable()) {
            auto started = thread_.start([](void* context) noexcept {
                static_cast<WatchPoller*>(context)->run();
            }, this);
            if (!started) return started;
        }
        request.socket = pal::to_socket(native);
        request.mask = mask;
        request.waker = waker;
        request.error = {};
        request.done.store(false, std::memory_order_relaxed);
        request.active = true;
        request.previous = nullptr;
        request.next = pending_;
        if (pending_) pending_->previous = &request;
        pending_ = &request;
        return {};
    }

    /// Acquiring Mutation interrupts the current snapshot before touching it;
    /// return fences both native socket references and the single copied wake.
    void cancel(WatchRequest& request) noexcept {
        Mutation mutation{*this};
        if (request.active) complete(request, std::make_error_code(std::errc::operation_canceled));
    }

    void fail_all(error_code error) noexcept {
        Mutation mutation{*this};
        if (!failure_) failure_ = error;
        while (pending_) complete(*pending_, failure_);
    }

    void stop() noexcept {
        {
            Mutation mutation{*this};
            stopped_ = true;
            while (pending_) complete(*pending_, std::make_error_code(std::errc::operation_canceled));
        }
        if (thread_.joinable()) thread_.join();
        // EventLoop's lifetime gate excludes reserve/submit/teardown here.
        // Also fence notifiers which already entered before stopped_ became
        // visible. No sender can retain a socket across close/reuse.
        std::lock_guard control_lock{control_mutex_};
        const auto writer = control_write_.exchange(pal::invalid_socket, std::memory_order_acq_rel);
        if (writer != pal::invalid_socket) ::closesocket(writer);
        if (control_read_ != pal::invalid_socket) ::closesocket(control_read_);
        control_read_ = pal::invalid_socket;
    }

private:
    // Notify BEFORE acquiring the snapshot lock. The counter prevents the
    // consumer from draining that signal and entering another blocking poll
    // ahead of a mutator that has not acquired the mutex yet.
    class Mutation {
    public:
        explicit Mutation(WatchPoller& poller) noexcept : poller_(poller) {
            poller_.mutators_.fetch_add(1, std::memory_order_acq_rel);
            poller_.notify();
            lock_ = std::unique_lock<std::mutex>{poller_.mutex_};
            poller_.check_control_error();
        }
        ~Mutation() {
            poller_.mutators_.fetch_sub(1, std::memory_order_release);
        }
    private:
        WatchPoller& poller_;
        std::unique_lock<std::mutex> lock_{};
    };

    [[nodiscard]] status<error_code> open_control() noexcept {
        if (control_read_ != pal::invalid_socket) return {};
        if (auto started = pal::ensure_winsock(); !started) return started;
        const auto reader = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (reader == INVALID_SOCKET) return fail(pal::last_error());
        const auto writer = ::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        if (writer == INVALID_SOCKET) {
            const auto error = pal::last_error();
            ::closesocket(reader);
            return fail(error);
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        int size = sizeof(address);
        u_long nonblocking = 1;
        if (::bind(reader, reinterpret_cast<sockaddr*>(&address), size) == SOCKET_ERROR ||
            ::getsockname(reader, reinterpret_cast<sockaddr*>(&address), &size) == SOCKET_ERROR ||
            ::connect(writer, reinterpret_cast<sockaddr*>(&address), size) == SOCKET_ERROR ||
            ::ioctlsocket(reader, FIONBIO, &nonblocking) == SOCKET_ERROR ||
            ::ioctlsocket(writer, FIONBIO, &nonblocking) == SOCKET_ERROR) {
            const auto error = pal::last_error();
            ::closesocket(writer);
            ::closesocket(reader);
            return fail(error);
        }
        control_read_ = reader;
        control_write_.store(writer, std::memory_order_release);
        return {};
    }

    void notify() noexcept {
        std::lock_guard control_lock{control_mutex_};
        const auto socket = control_write_.load(std::memory_order_acquire);
        if (socket != pal::invalid_socket) {
            const char byte = 0;
            if (::send(socket, &byte, 1, 0) == SOCKET_ERROR) {
                const int error = ::WSAGetLastError();
                // A full control buffer already has a wake outstanding. All
                // other failures poison admission; the bounded poll backstop
                // guarantees a stranded consumer still observes that poison.
                if (error != WSAEWOULDBLOCK)
                    control_error_.store(error, std::memory_order_release);
            }
        }
    }

    void check_control_error() noexcept {
        if (const int error = control_error_.load(std::memory_order_acquire); error != 0) {
            if (!failure_) failure_ = pal::wsa_error(error);
            while (pending_) complete(*pending_, failure_);
        }
    }

    // Requires mutex_. Completion is single-shot: no cancellation wake outside
    // this function, and done is the final callback-retirement publication.
    void complete(WatchRequest& request, error_code error) noexcept {
        if (request.previous) request.previous->next = request.next;
        else pending_ = request.next;
        if (request.next) request.next->previous = request.previous;
        request.next = nullptr;
        request.previous = nullptr;
        request.active = false;
        request.error = error;
        std::exchange(request.waker, Waker{}).wake();
        request.done.store(true, std::memory_order_release);
    }

    void run() noexcept {
        for (;;) {
            std::unique_lock lock{mutex_};
            if (stopped_) return;
            check_control_error();
            if (failure_) return;
            if (mutators_.load(std::memory_order_acquire) != 0) {
                lock.unlock();
                std::this_thread::yield();
                continue;
            }
            std::size_t count = 1;
            descriptors_[0] = {control_read_, POLLRDNORM, 0};
            requests_[0] = nullptr;
            for (auto* request = pending_; request; request = request->next) {
                descriptors_[count] = {request->socket, poll_interest(request->mask), 0};
                requests_[count++] = request;
            }
            // UDP wake delivery is not a retirement guarantee. A bounded
            // backstop covers a failed/lost control notification (including
            // stop with no pending watches) without a mutex acquisition hang.
            const int result = ::WSAPoll(descriptors_.get(), static_cast<ULONG>(count), 100);
            if (result == SOCKET_ERROR) {
                const auto error = pal::last_error();
                if (error == std::errc::interrupted) continue;
                if (!failure_) failure_ = error;
                while (pending_) complete(*pending_, failure_);
                // No spinning on a permanently failed transport. Admissions
                // see failure_; stop() can simply join this retired helper.
                return;
            }
            if (descriptors_[0].revents != 0) {
                char bytes[128];
                // Bound draining so continuous foreign notifications cannot
                // starve the mutator waiting for snapshot retirement.
                for (unsigned batch = 0; batch != 16; ++batch) {
                    // Empty UDP datagrams are consumed too, not EOF.
                    if (::recv(control_read_, bytes, sizeof(bytes), 0) >= 0) continue;
                    const int error = ::WSAGetLastError();
                    if (error != WSAEWOULDBLOCK) {
                        control_error_.store(error, std::memory_order_release);
                        check_control_error();
                        return;
                    }
                    break;
                }
            }
            for (std::size_t i = 1; i < count; ++i) {
                if (descriptors_[i].revents != 0) {
                    auto ready = watch_events(descriptors_[i].revents, requests_[i]->mask);
                    complete(*requests_[i], ready ? error_code{} : ready.error());
                }
            }
        }
    }

    std::mutex mutex_{};
    std::mutex control_mutex_{};
    std::atomic<int> control_error_{0};
    std::atomic<unsigned> mutators_{0};
    std::atomic<pal::NativeSocket> control_write_{pal::invalid_socket};
    pal::NativeSocket control_read_ = pal::invalid_socket;
    muxio::detail::NativeThread thread_{};
    std::unique_ptr<WSAPOLLFD[]> descriptors_{};
    std::unique_ptr<WatchRequest*[]> requests_{};
    std::size_t capacity_ = 0;
    std::size_t reserved_ = 0;
    WatchRequest* pending_ = nullptr;
    error_code failure_{};
    bool stopped_ = false;
};
} // namespace muxio::io::detail
#endif
