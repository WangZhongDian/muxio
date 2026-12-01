#pragma once

#include <cstddef>
#include <new>

#include <muxio/core/config.hpp>

namespace muxio::detail {

/// Thread-local size-classed allocator for coroutine frames and task controls.
/// The steady state reuses blocks from the owning thread's free lists, so
/// repeated spawn/finish cycles do not touch the system allocator. Blocks above
/// the largest class fall back to the ordinary heap.
class FramePool {
public:
    static constexpr std::size_t min_class = 128;
    static constexpr std::size_t max_class = 8192;
    static constexpr std::size_t class_step = 128;
    static constexpr std::size_t class_count = max_class / class_step;
    static constexpr std::size_t per_class_limit = 1024;

    [[nodiscard]] static void* allocate(std::size_t size) noexcept {
        if (size > max_class) {
            return ::operator new(size, std::nothrow);
        }
        const std::size_t index = class_index(size);
        FreeNode* node = cache().free[index];
        if (node != nullptr) {
            cache().free[index] = node->next;
            --cache().count[index];
            return node;
        }
        return ::operator new(class_size(index), std::nothrow);
    }

    static void deallocate(void* block, std::size_t size) noexcept {
        if (block == nullptr) {
            return;
        }
        if (size > max_class) {
            ::operator delete(block);
            return;
        }
        const std::size_t index = class_index(size);
        if (cache().count[index] < per_class_limit) {
            auto* node = static_cast<FreeNode*>(block);
            node->next = cache().free[index];
            cache().free[index] = node;
            ++cache().count[index];
            return;
        }
        ::operator delete(block);
    }

    [[nodiscard]] static constexpr std::size_t class_size(std::size_t index) noexcept {
        return min_class + index * class_step;
    }

    /// Return this thread's cached blocks to the system allocator. Diagnostic
    /// tools that compare heap snapshots use this to separate allocator caches
    /// from live coroutine frames.
    static void release_thread_cache() noexcept {
        Cache& cached = FramePool::cache();
        for (std::size_t i = 0; i < class_count; ++i) {
            FreeNode* node = cached.free[i];
            while (node != nullptr) {
                FreeNode* next = node->next;
                ::operator delete(node);
                node = next;
            }
            cached.free[i] = nullptr;
            cached.count[i] = 0;
        }
    }

private:
    struct FreeNode {
        FreeNode* next;
    };

    [[nodiscard]] static constexpr std::size_t class_index(std::size_t size) noexcept {
        if (size <= min_class) {
            return 0;
        }
        return (size - min_class + class_step - 1) / class_step;
    }

    struct Cache {
        FreeNode* free[class_count] = {};
        std::size_t count[class_count] = {};

        ~Cache() {
            for (std::size_t i = 0; i < class_count; ++i) {
                FreeNode* node = free[i];
                while (node != nullptr) {
                    FreeNode* next = node->next;
                    ::operator delete(node);
                    node = next;
                }
            }
        }
    };

    static Cache& cache() noexcept;
};

inline FramePool::Cache& FramePool::cache() noexcept {
    static thread_local Cache value;
    return value;
}

} // namespace muxio::detail
