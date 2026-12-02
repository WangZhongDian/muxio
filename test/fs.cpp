#include <muxio/muxio.hpp>

#include <array>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>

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
    if (g_fail == 0) {
        std::printf("ALL FS TESTS PASSED\n");
        return 0;
    }
    std::printf("FAILED (%d)\n", g_fail);
    return 1;
}
