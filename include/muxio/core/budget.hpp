#pragma once

#include <cstdint>

namespace muxio::detail {

/// Per-poll cooperative budget. A task may execute at most this many
/// immediately-ready `co_await` expressions before it is forced to yield to the
/// scheduler. The worst case is a busy loop whose awaits are always satisfied
/// synchronously (an uncontended mutex, a channel with queued items, a level
/// triggered cancellation token): without a budget it would monopolize its
/// worker forever.
inline constexpr std::uint32_t cooperative_poll_budget = 128;

/// Mutable budget owned by one TaskControl and published through a thread-local
/// pointer for the duration of a poll. Every cheap fast path calls
/// poll_budget_consume(); the first failure makes the awaiter keep whatever it
/// already acquired, wake the task and suspend, so the re-poll goes behind
/// other runnable work.
struct PollBudget {
    std::uint32_t remaining = cooperative_poll_budget;
    std::uint32_t consumed = 0;
    bool exhausted = false;

    void reset() noexcept {
        remaining = cooperative_poll_budget;
        consumed = 0;
        exhausted = false;
    }
};

inline thread_local PollBudget* t_poll_budget = nullptr;

class PollBudgetScope {
public:
    explicit PollBudgetScope(PollBudget& budget) noexcept : previous_(t_poll_budget) {
        t_poll_budget = &budget;
    }
    ~PollBudgetScope() { t_poll_budget = previous_; }

    PollBudgetScope(const PollBudgetScope&) = delete;
    PollBudgetScope& operator=(const PollBudgetScope&) = delete;

private:
    PollBudget* previous_;
};

/// Consume one unit of the current poll's budget. Returns false once exhausted;
/// callers must then re-enqueue the task and suspend instead of continuing.
/// Outside a scheduler poll (no active scope) consumption always succeeds.
[[nodiscard]] inline bool poll_budget_consume() noexcept {
    auto* budget = t_poll_budget;
    if (budget == nullptr) {
        return true;
    }
    if (budget->remaining == 0) {
        budget->exhausted = true;
        return false;
    }
    --budget->remaining;
    ++budget->consumed;
    return true;
}

} // namespace muxio::detail
