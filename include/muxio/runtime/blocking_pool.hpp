#pragma once

#include <chrono>
#include <concepts>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <expected>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <utility>

#include <muxio/core/budget.hpp>
#include <muxio/core/concepts.hpp>
#include <muxio/core/error.hpp>
#include <muxio/core/waker.hpp>
#include <muxio/coro/task.hpp>
#include <muxio/pal/thread.hpp>
#include <muxio/runtime/context.hpp>

namespace muxio {

/// Blocking-pool sizing and idle-thread retirement. Worker threads are created
/// on demand up to `max_threads`; an idle worker exits after `keep_alive` as
/// long as at least `min_threads` remain resident.
struct BlockingPoolOptions {
    std::size_t max_threads = 256;
    std::size_t min_threads = 0;
    std::chrono::milliseconds keep_alive{30'000};
};

namespace detail {

class BlockingJob {
public:
    BlockingJob() = default;
    BlockingJob(const BlockingJob&) = delete;
    BlockingJob& operator=(const BlockingJob&) = delete;
    virtual ~BlockingJob() = default;

    virtual void run() noexcept = 0;
};

/// Shared hand-off between a blocking worker and the awaiting coroutine. The
/// worker owns one reference until it finishes, so a cancelled or dropped
/// waiter never invalidates the job's result storage.
template <TaskValue Result>
struct BlockingState {
    std::mutex mutex{};
    std::optional<Result> result{};
    Waker waker{};
    bool completed = false;
    bool cancelled = false;

    void complete(Result value) noexcept {
        {
            std::lock_guard lock{mutex};
            if (completed) {
                return;
            }
            result.emplace(std::move(value));
            completed = true;
            // The state mutex also pins the waiting task until wake has been
            // published. A copied Waker alone does not retain its TaskControl.
            // wake only enqueues; user code never runs under this lock.
            std::exchange(waker, Waker{}).wake();
        }
    }
};

template <typename F, TaskValue Result>
    requires std::invocable<F&>
class BlockingFnJob final : public BlockingJob {
public:
    BlockingFnJob(F fn, std::shared_ptr<BlockingState<Result>> state)
        : fn_(std::move(fn)), state_(std::move(state)) {}

    void run() noexcept override {
        if constexpr (std::is_void_v<std::invoke_result_t<F&>>) {
            fn_();
            state_->complete(Result{});
        } else {
            // ResultTraits flattens an expected return instead of nesting a
            // second transport error around it.
            state_->complete(Result{fn_()});
        }
    }

private:
    F fn_;
    std::shared_ptr<BlockingState<Result>> state_;
};

} // namespace detail

/// Dynamic pool that isolates synchronous blocking calls from scheduler
/// workers. It is owned by a Runtime and persists across `block_on` sessions.
/// Shutdown drains already-admitted jobs and waits for the worker threads to
/// exit; a job that never returns therefore also holds shutdown.
class BlockingPool {
public:
    explicit BlockingPool(BlockingPoolOptions options = {}) noexcept
        : options_(normalize(options)) {}

    BlockingPool(const BlockingPool&) = delete;
    BlockingPool& operator=(const BlockingPool&) = delete;
    ~BlockingPool() { shutdown(); }

    /// Adjust sizing before the first job. A pool that already spawned a
    /// worker rejects reconfiguration instead of silently resizing.
    [[nodiscard]] status<error_code> configure(BlockingPoolOptions options) noexcept {
        std::lock_guard lock{mutex_};
        if (live_ != 0 || !queue_.empty() || stopping_) {
            return fail(std::errc::operation_not_permitted);
        }
        options_ = normalize(options);
        return {};
    }

    [[nodiscard]] status<error_code> submit(std::unique_ptr<detail::BlockingJob> job) noexcept {
        if (job == nullptr) {
            return fail(std::errc::invalid_argument);
        }
        std::lock_guard lock{mutex_};
        if (stopping_) {
            return fail(std::errc::operation_not_permitted);
        }
        // Include this submission when deciding whether to grow, but do not
        // publish it until startup succeeds. Launch and admission share this
        // lock: neither an old worker nor the new one can take a rejected job.
        const bool spawn = live_ < options_.max_threads &&
                           (idle_ == 0 || queue_.size() >= idle_);
        if (spawn) {
            ++live_;
            auto started = detail::NativeThread::start_detached(
                [](void* context) noexcept {
                    static_cast<BlockingPool*>(context)->worker_loop();
                },
                this);
            if (!started) {
                --live_;
                return fail(started.error());
            }
            // The worker is already detached; it decrements live_ on retirement
            // and shutdown waits for that count before destroying pool storage.
        }
        queue_.push_back(std::move(job));
        if (queue_.size() >= idle_) {
            cv_.notify_all();
        } else {
            cv_.notify_one();
        }
        return {};
    }

    void shutdown() noexcept {
        {
            std::lock_guard lock{mutex_};
            stopping_ = true;
            cv_.notify_all();
        }
        std::unique_lock lock{mutex_};
        drained_cv_.wait(lock, [this] { return live_ == 0; });
    }

    [[nodiscard]] std::size_t thread_count() const noexcept {
        std::lock_guard lock{mutex_};
        return live_;
    }
    [[nodiscard]] std::size_t idle_threads() const noexcept {
        std::lock_guard lock{mutex_};
        return idle_;
    }
    [[nodiscard]] std::size_t queued_jobs() const noexcept {
        std::lock_guard lock{mutex_};
        return queue_.size();
    }
    [[nodiscard]] std::size_t completed_jobs() const noexcept {
        std::lock_guard lock{mutex_};
        return completed_;
    }
    [[nodiscard]] BlockingPoolOptions options() const noexcept {
        std::lock_guard lock{mutex_};
        return options_;
    }

private:
    [[nodiscard]] static BlockingPoolOptions normalize(BlockingPoolOptions options) noexcept {
        if (options.max_threads == 0) {
            options.max_threads = 1;
        }
        if (options.min_threads > options.max_threads) {
            options.min_threads = options.max_threads;
        }
        if (options.keep_alive.count() <= 0) {
            options.keep_alive = std::chrono::milliseconds{1};
        }
        return options;
    }

    void worker_loop() noexcept {
        for (;;) {
            std::unique_ptr<detail::BlockingJob> job;
            {
                std::unique_lock lock{mutex_};
                ++idle_;
                if (queue_.empty()) {
                    if (stopping_) {
                        retire_locked();
                        return;
                    }
                    if (live_ > options_.min_threads) {
                        (void)cv_.wait_for(lock, options_.keep_alive, [this] {
                            return stopping_ || !queue_.empty();
                        });
                        if (queue_.empty() &&
                            (stopping_ || live_ > options_.min_threads)) {
                            retire_locked();
                            return;
                        }
                    } else {
                        cv_.wait(lock, [this] {
                            return stopping_ || !queue_.empty();
                        });
                        if (queue_.empty()) {
                            retire_locked();
                            return;
                        }
                    }
                }
                --idle_;
                job = std::move(queue_.front());
                queue_.pop_front();
            }
            job->run();
            job.reset();
            {
                std::lock_guard lock{mutex_};
                ++completed_;
            }
        }
    }

    // Called with the queue mutex held. The last worker leaving a stopping pool
    // publishes quiescence for shutdown().
    void retire_locked() noexcept {
        --idle_;
        --live_;
        if (live_ == 0) {
            drained_cv_.notify_all();
        }
    }

    mutable std::mutex mutex_{};
    std::condition_variable cv_{};
    std::condition_variable drained_cv_{};
    std::deque<std::unique_ptr<detail::BlockingJob>> queue_{};
    BlockingPoolOptions options_{};
    std::size_t live_ = 0;
    std::size_t idle_ = 0;
    std::size_t completed_ = 0;
    bool stopping_ = false;
};

namespace detail {

template <typename F>
    requires std::invocable<F&>
using blocking_invoke_result_t = std::invoke_result_t<std::remove_reference_t<F>&>;

template <TaskValue R>
using blocking_result_t =
    typename ResultTraits<std::remove_cvref_t<R>>::result_type;

/// A flattened blocking result may need to report cancellation in the
/// producer's own error domain.
template <TaskValue R>
struct BlockingErrorOk : std::true_type {};

template <TaskValue V, ExpectedError E>
    requires TaskValue<std::expected<V, E>>
struct BlockingErrorOk<std::expected<V, E>>
    : std::bool_constant<RuntimeError<E>> {};

/// Awaitable for one submitted blocking job. Cancellation only abandons the
/// wait: the synchronous function keeps running on its pool thread and its
/// result is destroyed when the worker releases the shared state.
template <TaskValue Result>
class BlockingAwaiter {
public:
    explicit BlockingAwaiter(std::shared_ptr<BlockingState<Result>> state) noexcept
        : state_(std::move(state)) {
        cancellation_.ctx = this;
        cancellation_.fn = [](CancellationNode* node) noexcept {
            auto* self = static_cast<BlockingAwaiter*>(node->ctx);
            Waker wake{};
            {
                std::lock_guard lock{self->state_->mutex};
                self->cancelled_ = true;
                wake = std::exchange(self->state_->waker, Waker{});
            }
            wake.wake();
        };
    }

    BlockingAwaiter(const BlockingAwaiter&) = delete;
    BlockingAwaiter& operator=(const BlockingAwaiter&) = delete;

    ~BlockingAwaiter() {
        (void)cancellation_.disarm();
        if (state_ != nullptr) {
            std::lock_guard lock{state_->mutex};
            state_->waker = Waker{};
        }
    }

    [[nodiscard]] bool await_ready() const noexcept {
        if (state_ == nullptr) {
            return true;
        }
        {
            std::lock_guard lock{state_->mutex};
            if (!state_->completed) {
                return false;
            }
        }
        return muxio::detail::poll_budget_consume();
    }

    template <PromiseWithWaker Promise>
        requires PromiseWithCancellation<Promise>
    bool await_suspend(std::coroutine_handle<Promise> handle) noexcept {
        if (state_ == nullptr) {
            return false;
        }
        control_ = &handle.promise().control();
        if (!handle.promise().cancellation_root().arm(cancellation_)) {
            cancelled_ = true;
            return false;
        }
        std::lock_guard lock{state_->mutex};
        // The completion callback takes the same lock, so registering the
        // waker and observing completion is a single atomic step.
        if (cancelled_ || state_->completed) {
            if (!muxio::detail::poll_budget_consume()) {
                handle.promise().waker().wake();
                return true;
            }
            return false;
        }
        state_->waker = handle.promise().waker();
#if MUXIO_DIAGNOSTICS
        control_->diagnostics.update_wait(diagnostics::WaitKind::blocking,
                                          reinterpret_cast<std::uintptr_t>(state_.get()));
#endif
        return true;
    }

    [[nodiscard]] Result await_resume() {
        (void)cancellation_.disarm();
        if (state_ == nullptr) {
            return fail_result<Result>(
                std::make_error_code(std::errc::state_not_recoverable));
        }
        std::lock_guard lock{state_->mutex};
        if (cancelled_ ||
            (control_ != nullptr && control_->cancellation_pending())) {
            state_->waker = Waker{};
            return fail_result<Result>(
                std::make_error_code(std::errc::operation_canceled));
        }
        if (!state_->completed || !state_->result.has_value()) {
            return fail_result<Result>(
                std::make_error_code(std::errc::state_not_recoverable));
        }
        Result result = std::move(*state_->result);
        state_->result.reset();
        return result;
    }

private:
    std::shared_ptr<BlockingState<Result>> state_;
    TaskControl* control_ = nullptr;
    CancellationNode cancellation_{};
    bool cancelled_ = false;
};

} // namespace detail

/// Owning handle for a blocking job. Dropping the handle does not stop the
/// function; the pool still completes it and discards the unobserved result.
template <TaskValue Result>
class BlockingJoinHandle {
public:
    using result_type = Result;
    using Awaiter = detail::BlockingAwaiter<Result>;

    BlockingJoinHandle() noexcept = default;
    explicit BlockingJoinHandle(std::shared_ptr<detail::BlockingState<Result>> state) noexcept
        : state_(std::move(state)) {}

    BlockingJoinHandle(BlockingJoinHandle&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)) {}
    BlockingJoinHandle& operator=(BlockingJoinHandle&& other) noexcept {
        if (this != &other) {
            state_ = std::exchange(other.state_, nullptr);
        }
        return *this;
    }
    BlockingJoinHandle(const BlockingJoinHandle&) = delete;
    BlockingJoinHandle& operator=(const BlockingJoinHandle&) = delete;

    [[nodiscard]] bool valid() const noexcept { return state_ != nullptr; }

    [[nodiscard]] Awaiter operator co_await() & noexcept {
        return Awaiter{std::exchange(state_, nullptr)};
    }
    [[nodiscard]] Awaiter operator co_await() && noexcept {
        return Awaiter{std::exchange(state_, nullptr)};
    }

private:
    std::shared_ptr<detail::BlockingState<Result>> state_{};
};

/// Submit `fn` to the current runtime's blocking pool. The returned handle is
/// awaitable from any runtime task. Without an active runtime/pool, or when
/// admission fails, it contains a ready error without invoking `fn`.
/// `fn` must be invocable without arguments.
///
/// Awaiting yields the function's value directly. A plain value gains one
/// `error_code` layer for cancellation/state; an `expected<T, E>` keeps its own
/// error domain. Cancellation or dropping the handle abandons only the wait:
/// the worker still runs `fn` and destroys its result. Any descriptor, handle
/// or other resource in that result must therefore be owned by an RAII type; a
/// bare integer fd would leak when nobody observes it.
template <typename F>
    requires std::invocable<F&> &&
             detail::BlockingErrorOk<
                 std::remove_cvref_t<std::invoke_result_t<F&>>>::value
[[nodiscard]] auto spawn_blocking(F&& fn)
    -> BlockingJoinHandle<
        detail::blocking_result_t<detail::blocking_invoke_result_t<F>>> {
    using result_type =
        detail::blocking_result_t<detail::blocking_invoke_result_t<F>>;
    auto state = std::make_shared<detail::BlockingState<result_type>>();
    if (t_runtime == nullptr || t_runtime->blocking_pool() == nullptr) {
        state->complete(detail::fail_result<result_type>(
            std::make_error_code(std::errc::operation_not_permitted)));
        return BlockingJoinHandle<result_type>{std::move(state)};
    }
    // Share public task admission's fault/drain gate. A ticket won before the
    // fault may submit; later calls cannot introduce new blocking side effects.
    auto admitted = t_runtime->try_admit();
    if (!admitted) {
        state->complete(detail::fail_result<result_type>(admitted.error()));
        return BlockingJoinHandle<result_type>{std::move(state)};
    }
    auto job = std::make_unique<
        detail::BlockingFnJob<std::decay_t<F>, result_type>>(
        std::forward<F>(fn), state);
    auto submitted = t_runtime->blocking_pool()->submit(std::move(job));
    t_runtime->finish_admission();
    if (!submitted) {
        state->complete(detail::fail_result<result_type>(submitted.error()));
    }
    return BlockingJoinHandle<result_type>{std::move(state)};
}

} // namespace muxio
