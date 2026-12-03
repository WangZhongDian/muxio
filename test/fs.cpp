#include <muxio/muxio.hpp>

#include <array>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>

#if defined(__linux__)
#  include <csignal>
#  include <fcntl.h>
#  include <sys/resource.h>
#  include <sys/stat.h>
#  include <unistd.h>
#endif

namespace mx = muxio;
namespace fs = muxio::fs;
namespace pal = muxio::pal;

static int g_fail = 0;

#define CHECK(condition)                                                       \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            ++g_fail;                                                          \
        }                                                                      \
    } while (0)

#define REQUIRE(condition)                                                     \
    do {                                                                       \
        if (!(condition)) {                                                    \
            std::printf("FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);   \
            co_return false;                                                   \
        }                                                                      \
    } while (0)

static auto make_path(const char* name) -> std::string {
    const auto base = std::filesystem::temp_directory_path();
    const std::string suffix = std::to_string(mx::Clock::now_ns());
    return (base / ("muxio_fs_" + suffix + "_" + name)).string();
}

static mx::task<mx::expected<bool, mx::error_code>> file_probe() {
    const std::string root = make_path("root");
    auto created = co_await fs::create_dir_all(root);
    REQUIRE(created.has_value());
    const std::string path = root + "/data.txt";

    auto written = co_await fs::write(path, std::string_view{"hello"});
    REQUIRE(written.has_value());
    auto appended = co_await fs::append(path, std::string_view{" world"});
    REQUIRE(appended.has_value());
    auto contents = co_await fs::read(path);
    REQUIRE(contents.has_value());
    REQUIRE(*contents == "hello world");

    auto meta = co_await fs::metadata(path);
    REQUIRE(meta.has_value());
    REQUIRE(meta->is_file);
    REQUIRE(!meta->is_directory);
    REQUIRE(meta->size == 11);

    auto file = co_await fs::open(path, fs::OpenOptions{.read = true});
    REQUIRE(file.has_value());
    auto file_meta = file->metadata();
    REQUIRE(file_meta.has_value());
    REQUIRE(file_meta->is_file);
    REQUIRE(file_meta->size == 11);
    std::array<std::byte, 5> first{};
    auto read_first = co_await file->read(first);
    REQUIRE(read_first.has_value());
    REQUIRE(*read_first == 5);
    REQUIRE((std::string_view{reinterpret_cast<const char*>(first.data()), 5} == "hello"));
    std::array<std::byte, 6> second{};
    auto read_second = co_await file->read(second);
    REQUIRE(read_second.has_value());
    REQUIRE(*read_second == 6);
    REQUIRE((std::string_view{reinterpret_cast<const char*>(second.data()), 6} == " world"));
    file->close();

    auto writer = co_await fs::open(path, fs::OpenOptions{.write = true});
    REQUIRE(writer.has_value());
    std::array<std::byte, 2> patch{std::byte{'H'}, std::byte{'I'}};
    auto patched = co_await writer->write_at(patch, 0);
    REQUIRE(patched.has_value());
    REQUIRE(*patched == 2);
    auto synced = co_await writer->sync();
    REQUIRE(synced.has_value());
    writer->close();

    auto patched_contents = co_await fs::read(path);
    REQUIRE(patched_contents.has_value());
    REQUIRE(*patched_contents == "HIllo world");

    const std::string copy = root + "/copy.txt";
    auto copied = co_await fs::copy_file(path, copy);
    REQUIRE(copied.has_value());
    const std::string moved = root + "/moved.txt";
    auto renamed = co_await fs::rename_file(copy, moved);
    REQUIRE(renamed.has_value());
    auto removed = co_await fs::remove_file(moved);
    REQUIRE(removed.has_value());
    auto missing = co_await fs::read(moved);
    REQUIRE(!missing.has_value());

    auto removed_root = co_await fs::remove_dir_all(root);
    REQUIRE(removed_root.has_value());
    co_return true;
}

static mx::task<mx::expected<bool, mx::error_code>> large_file_probe() {
    const std::string root = make_path("large");
    auto created = co_await fs::create_dir_all(root);
    REQUIRE(created.has_value());
    const std::string path = root + "/large.bin";
    std::string payload(256 * 1024, '\0');
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>(i * 17);
    }
    auto written = co_await fs::write(path, std::string_view{payload});
    REQUIRE(written.has_value());
    auto read_back = co_await fs::read(path);
    REQUIRE(read_back.has_value());
    REQUIRE(read_back->size() == payload.size());
    REQUIRE(*read_back == payload);
    auto removed = co_await fs::remove_dir_all(root);
    REQUIRE(removed.has_value());
    co_return true;
}

#if defined(_WIN32)
// Exercise the blocking PAL fallback directly on a non-associated overlapped
// handle. The async fs façade uses IOCP, so this is the safety net used when
// native completion is unavailable.
static mx::task<mx::expected<bool, mx::error_code>> blocking_pal_probe() {
    const std::string path = make_path("blocking_pal");
    auto opened = pal::open_file(
        path, pal::FileOptions{.read = false, .write = true, .create = true,
                               .truncate = true});
    REQUIRE(opened.has_value());
    constexpr std::string_view payload{"blocking"};
    auto written =
        pal::write_file_at(*opened, 0, payload.data(), payload.size());
    REQUIRE(written.has_value());
    REQUIRE(*written == payload.size());
    auto synced = pal::sync_file(*opened);
    REQUIRE(synced.has_value());
    pal::close_file(*opened);

    auto reader = pal::open_file(path, pal::FileOptions{.read = true});
    REQUIRE(reader.has_value());
    std::array<char, 32> buffer{};
    auto read = pal::read_file_at(*reader, 0, buffer.data(), buffer.size());
    REQUIRE(read.has_value());
    REQUIRE(*read == payload.size());
    REQUIRE((std::string_view{buffer.data(), *read} == payload));
    auto eof = pal::read_file_at(*reader, 4096, buffer.data(), buffer.size());
    REQUIRE(eof.has_value());
    REQUIRE(*eof == 0);
    pal::close_file(*reader);
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
    co_return true;
}
#endif

#if defined(__linux__)
static int count_open_fds() noexcept {
    std::error_code error;
    int count = 0;
    std::filesystem::directory_iterator iterator{"/proc/self/fd", error};
    const std::filesystem::directory_iterator end;
    while (!error && iterator != end) {
        ++count;
        iterator.increment(error);
    }
    return error ? -1 : count;
}

// A cancelled open leaves the pool worker blocked inside open(2). Its late
// descriptor must be wrapped in an owning FileState so the abandoned result
// closes it instead of leaking a bare integer.
static mx::task<mx::expected<bool, mx::error_code>> cancelled_open_probe() {
    const std::string root = make_path("cancel_open");
    auto created = co_await fs::create_dir_all(root);
    REQUIRE(created.has_value());
    const std::string fifo = root + "/fifo";
    REQUIRE(::mkfifo(fifo.c_str(), 0600) == 0);

    const int baseline = count_open_fds();
    REQUIRE(baseline >= 0);

    auto opened = mx::spawn(fs::open(fifo, fs::OpenOptions{.read = true}));
    REQUIRE(opened.has_value());
    auto ready = co_await mx::sleep_for(std::chrono::milliseconds{20});
    REQUIRE(ready.has_value());
    opened->cancel();
    // Release a blocked open(2)/IORING_OP_OPENAT before joining the cancelled
    // operation: a completion backend cannot retire the request until the
    // kernel returns it.
    const int writer = ::open(fifo.c_str(), O_WRONLY);
    REQUIRE(writer >= 0);

    auto joined = co_await std::move(*opened);
    const bool opened_before_cancel =
        joined.has_value() && joined->has_value();
    if (!opened_before_cancel) {
        // Cooperative cancellation may be reported by the join or by the
        // inner open result, depending on which layer observes it first.
        REQUIRE(joined.has_value() ||
                joined.error() ==
                    std::make_error_code(std::errc::operation_canceled));
        if (joined.has_value()) {
            REQUIRE(!joined->has_value());
            REQUIRE(joined->error() ==
                    std::make_error_code(std::errc::operation_canceled));
        }
    } else {
        // io_uring can complete the FIFO open before cancellation reaches it;
        // release the observed handle and still verify descriptor accounting.
        joined->value().close();
    }

    for (int attempt = 0; attempt < 200; ++attempt) {
        auto slept = co_await mx::sleep_for(std::chrono::milliseconds{2});
        REQUIRE(slept.has_value());
        const int current = count_open_fds();
        REQUIRE(current >= 0);
        if (current == baseline + 1) { // only the writer remains
            ::close(writer);
            auto removed = co_await fs::remove_dir_all(root);
            REQUIRE(removed.has_value());
            co_return true;
        }
    }
    ::close(writer);
    auto removed = co_await fs::remove_dir_all(root);
    REQUIRE(removed.has_value());
    co_return false;
}

// RLIMIT_FSIZE makes the first pwrite short. The one-shot write must continue
// until the buffer is persisted or report the failure; a short write must never
// be reported as success.
static mx::task<mx::expected<bool, mx::error_code>> partial_write_probe() {
    const std::string root = make_path("partial_write");
    auto created = co_await fs::create_dir_all(root);
    REQUIRE(created.has_value());
    const std::string path = root + "/short.bin";

    struct sigaction ignore {};
    struct sigaction previous {};
    ignore.sa_handler = SIG_IGN;
    sigemptyset(&ignore.sa_mask);
    REQUIRE(::sigaction(SIGXFSZ, &ignore, &previous) == 0);

    struct rlimit previous_limit {};
    REQUIRE(::getrlimit(RLIMIT_FSIZE, &previous_limit) == 0);
    struct rlimit limit = previous_limit;
    limit.rlim_cur = 4;
    REQUIRE(::setrlimit(RLIMIT_FSIZE, &limit) == 0);

    std::array<std::byte, 8> payload{};
    for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<std::byte>(i + 1);
    }
    auto written = co_await fs::write(
        path, std::span<const std::byte>{payload.data(), payload.size()});

    (void)::setrlimit(RLIMIT_FSIZE, &previous_limit);
    (void)::sigaction(SIGXFSZ, &previous, nullptr);

    auto meta = co_await fs::metadata(path);
    REQUIRE(meta.has_value());
    const bool consistent =
        !written.has_value() ||
        (meta->size == payload.size() && written.has_value());
    auto removed = co_await fs::remove_dir_all(root);
    REQUIRE(removed.has_value());
    co_return consistent;
}
#endif

int main() {
    for (int iteration = 0; iteration < 4; ++iteration) {
        {
            mx::LocalRuntime runtime;
            auto result = runtime.block_on(file_probe());
            CHECK(result && *result && **result);
        }
        {
            mx::DefaultRuntime runtime{mx::WorkStealingOptions{.worker_threads = 3}};
            auto result = runtime.block_on(large_file_probe());
            CHECK(result && *result && **result);
        }
    }
#if defined(_WIN32)
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(blocking_pal_probe());
        CHECK(result && *result && **result);
    }
#endif
#if defined(__linux__)
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(cancelled_open_probe());
        CHECK(result && *result && **result);
    }
    {
        mx::LocalRuntime runtime;
        auto result = runtime.block_on(partial_write_probe());
        CHECK(result && *result && **result);
    }
#endif
    if (g_fail == 0) {
        std::printf("ALL FS TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
