#include <muxio/muxio.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <span>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

namespace mx = muxio;
namespace fs = muxio::fs;
using namespace std::chrono_literals;

namespace {

constexpr std::size_t file_count = 4;
constexpr std::size_t chunk_size = 256 * 1024;
constexpr std::size_t chunks_per_file = 16;
constexpr std::uint64_t file_size =
    static_cast<std::uint64_t>(chunk_size) * chunks_per_file;

using file_result = mx::expected<bool, mx::error_code>;

[[nodiscard]] auto pattern_byte(std::size_t file, std::uint64_t index) noexcept
    -> std::byte {
    const auto value =
        static_cast<unsigned>((index * 131 + file * 17 + 0x5A) & 0xFF);
    return static_cast<std::byte>(value);
}

void fill_pattern(std::array<std::byte, chunk_size>& buffer, std::size_t file,
                  std::uint64_t base) {
    for (std::size_t i = 0; i < buffer.size(); ++i) {
        buffer[i] = pattern_byte(file, base + i);
    }
}

[[nodiscard]] auto temp_root() -> std::string {
    std::error_code error;
    auto base = std::filesystem::temp_directory_path(error);
    if (error) {
        base = ".";
    }
    const auto stamp = static_cast<unsigned long long>(
        std::chrono::steady_clock::now().time_since_epoch().count());
    return (base / ("muxio_async_fs_" + std::to_string(stamp))).string();
}

/// Independent heartbeat: it should keep ticking while file operations are
/// waiting in io_uring, IOCP or the blocking pool.
mx::task<std::size_t> heartbeat(std::atomic<bool>& stop,
                                std::atomic<std::size_t>& ticks) {
    std::size_t count = 0;
    while (!stop.load(std::memory_order_acquire)) {
        auto slept = co_await mx::sleep_for(1ms);
        if (!slept) {
            break;
        }
        ++count;
        ticks.store(count, std::memory_order_release);
        if (count % 5 == 0) {
            std::printf(".");
            std::fflush(stdout);
        }
    }
    co_return count;
}

mx::task<file_result> write_file(std::string path, std::size_t file) {
    auto opened = co_await fs::open(
        std::move(path), fs::OpenOptions{.write = true, .create = true,
                                         .truncate = true});
    if (!opened) {
        co_return mx::fail(opened.error());
    }
    std::array<std::byte, chunk_size> buffer{};
    for (std::size_t chunk = 0; chunk < chunks_per_file; ++chunk) {
        const std::uint64_t base =
            static_cast<std::uint64_t>(chunk) * chunk_size;
        fill_pattern(buffer, file, base);
        auto written = co_await opened->write(
            std::span<const std::byte>{buffer.data(), buffer.size()});
        if (!written) {
            co_return mx::fail(written.error());
        }
        if (*written != buffer.size()) {
            co_return mx::fail(std::errc::io_error);
        }
        // Give the heartbeat and the other file tasks a turn even on a
        // cached/fast path where the I/O completes synchronously.
        auto yielded = co_await mx::yield_now();
        if (!yielded) {
            co_return mx::fail(yielded.error());
        }
    }
    auto synced = co_await opened->sync();
    if (!synced) {
        co_return mx::fail(synced.error());
    }
    std::printf("  write file %zu done\n", file);
    co_return true;
}

mx::task<file_result> read_file(std::string path, std::size_t file) {
    auto opened = co_await fs::open(std::move(path), fs::OpenOptions{.read = true});
    if (!opened) {
        co_return mx::fail(opened.error());
    }
    std::array<std::byte, chunk_size> buffer{};
    std::uint64_t offset = 0;
    while (true) {
        auto n = co_await opened->read(buffer);
        if (!n) {
            co_return mx::fail(n.error());
        }
        if (*n == 0) {
            break;
        }
        for (std::size_t i = 0; i < *n; ++i) {
            if (buffer[i] != pattern_byte(file, offset + i)) {
                co_return mx::fail(std::errc::io_error);
            }
        }
        offset += *n;
        auto yielded = co_await mx::yield_now();
        if (!yielded) {
            co_return mx::fail(yielded.error());
        }
    }
    if (offset != file_size) {
        co_return mx::fail(std::errc::io_error);
    }
    std::printf("  read  file %zu verified (%llu KiB)\n", file,
                static_cast<unsigned long long>(offset / 1024));
    co_return true;
}

using child_handle = mx::JoinHandle<file_result>;

mx::task<mx::status<mx::error_code>> join_children(
    std::vector<child_handle>& children) {
    for (auto& child : children) {
        auto result = co_await std::move(child);
        if (!result) {
            co_return mx::fail(result.error());
        }
        if (!*result) {
            co_return mx::fail(std::errc::io_error);
        }
    }
    co_return mx::status<mx::error_code>{};
}

mx::task<mx::expected<bool, mx::error_code>> demo() {
    const std::string root = temp_root();
    auto created = co_await fs::create_dir_all(root);
    if (!created) {
        co_return mx::fail(created.error());
    }

    std::printf("async fs demo: %zu files x %llu KiB (%llu MiB total)\n",
                file_count,
                static_cast<unsigned long long>(file_size / 1024),
                static_cast<unsigned long long>(file_count * file_size /
                                                (1024 * 1024)));
#if defined(MUXIO_FS_NATIVE_IOCP)
    std::puts("file completion: Windows IOCP");
#elif defined(MUXIO_FS_NATIVE_URING)
    std::puts("file completion: Linux io_uring");
#else
    std::puts("file completion: spawn_blocking fallback");
#endif

    std::atomic<bool> stop{false};
    std::atomic<std::size_t> ticks{0};
    auto ticker_submission = mx::spawn(heartbeat(stop, ticks));
    if (!ticker_submission) {
        co_return mx::fail(ticker_submission.error());
    }
    auto ticker = std::move(*ticker_submission);

    std::vector<child_handle> writers;
    writers.reserve(file_count);
    const auto write_start = std::chrono::steady_clock::now();
    for (std::size_t file = 0; file < file_count; ++file) {
        auto submitted = mx::spawn(
            write_file(root + "/file_" + std::to_string(file) + ".bin", file));
        if (!submitted) {
            for (auto& child : writers) {
                child.cancel();
            }
            for (auto& child : writers) {
                (void)co_await std::move(child);
            }
            stop.store(true, std::memory_order_release);
            (void)co_await std::move(ticker);
            co_return mx::fail(submitted.error());
        }
        writers.push_back(std::move(*submitted));
    }
    auto writes = co_await join_children(writers);
    if (!writes) {
        stop.store(true, std::memory_order_release);
        (void)co_await std::move(ticker);
        co_return mx::fail(writes.error());
    }
    const auto write_end = std::chrono::steady_clock::now();

    std::vector<child_handle> readers;
    readers.reserve(file_count);
    const auto read_start = std::chrono::steady_clock::now();
    for (std::size_t file = 0; file < file_count; ++file) {
        auto submitted = mx::spawn(
            read_file(root + "/file_" + std::to_string(file) + ".bin", file));
        if (!submitted) {
            for (auto& child : readers) {
                child.cancel();
            }
            for (auto& child : readers) {
                (void)co_await std::move(child);
            }
            stop.store(true, std::memory_order_release);
            (void)co_await std::move(ticker);
            co_return mx::fail(submitted.error());
        }
        readers.push_back(std::move(*submitted));
    }
    auto reads = co_await join_children(readers);
    if (!reads) {
        stop.store(true, std::memory_order_release);
        (void)co_await std::move(ticker);
        co_return mx::fail(reads.error());
    }
    const auto read_end = std::chrono::steady_clock::now();

    stop.store(true, std::memory_order_release);
    auto heartbeat_result = co_await std::move(ticker);

    auto removed = co_await fs::remove_dir_all(root);
    if (!removed) {
        co_return mx::fail(removed.error());
    }

    const auto write_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              write_end - write_start)
                              .count();
    const auto read_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             read_end - read_start)
                             .count();
    std::printf("\nwrite phase: %lld ms\n", static_cast<long long>(write_ms));
    std::printf("read  phase: %lld ms\n", static_cast<long long>(read_ms));
    std::printf("heartbeat ticks while I/O was in flight: %zu\n",
                heartbeat_result);
    co_return true;
}

} // namespace

int main() {
    mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 2}};
    auto result = runtime.block_on(demo());
    if (!result) {
        std::printf("fs error: %s\n", result.error().message().c_str());
        return 1;
    }
    if (!*result) {
        return 1;
    }
    return 0;
}
