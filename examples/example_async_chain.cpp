#include <muxio/muxio.hpp>

#include <chrono>
#include <cstdio>
#include <expected>
#include <string>
#include <utility>

namespace mx = muxio;

using namespace std::chrono_literals;

namespace {

/// Application-level error. A chain may use any error type; this one is not
/// muxio::error_code and shows an explicit error-domain conversion.
struct AppError {
    int code;
};

struct EntryError {
    int code;
    explicit EntryError(mx::error_code error) : code(error.value()) {}
    explicit EntryError(AppError error) : code(error.code) {}
};

// AppError itself cannot represent runtime failures, so block_on(fetch()) is
// rejected. Map only the execution root into a runtime-capable error domain.

AppError to_app_error(mx::error_code error) { return AppError{error.value()}; }

mx::task<std::expected<int, mx::error_code>> connect() {
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(std::move(slept).error());
    }
    co_return 7;
}

mx::task<std::expected<int, AppError>> send_request(int connection) {
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(AppError{slept.error().value()});
    }
    co_return connection * 10;
}

/// Always-failing async step, used to demonstrate short-circuiting.
mx::task<std::expected<int, AppError>> reject_response(int) {
    co_return mx::fail(AppError{42});
}

/// Synchronous fallible step: parsing needs no suspension, so it is passed to
/// `and_then` directly instead of being wrapped in another coroutine.
std::expected<std::string, AppError> parse_response(int payload) {
    return std::string{"response-"} + std::to_string(payload);
}

/// Recovery step. `recover` keeps the value type and may select a new error
/// type; returning a value here turns the failure back into success.
mx::task<std::expected<std::string, AppError>> fallback(AppError error) {
    auto slept = co_await mx::sleep_for(1ms);
    if (!slept) {
        co_return mx::fail(AppError{slept.error().value()});
    }
    co_return std::string{"fallback-"} + std::to_string(error.code);
}

/// One-shot linear pipeline. The flow API keeps error propagation in the
/// pipeline and returns an ordinary task at the boundary.
mx::task<std::expected<std::string, AppError>> fetch() {
    return mx::flow(connect())
        .map_error(to_app_error)
        .and_then(send_request)
        .and_then(parse_response)
        .tap([](const std::string& body) {
            std::printf("  parsed %s\n", body.c_str());
        })
        .run();
}

/// Failure recovered by `recover`: the flow still ends in a success value.
mx::task<std::expected<std::string, AppError>> fetch_recovered() {
    return mx::flow(connect())
        .map_error(to_app_error)
        .and_then(send_request)
        .and_then(reject_response)
        .and_then(parse_response)
        .recover(fallback)
        .run();
}

/// No recovery: `tap_error` logs the failure and the caller receives the
/// exact application error.
mx::task<std::expected<std::string, AppError>> fetch_failed() {
    return mx::flow(connect())
        .map_error(to_app_error)
        .and_then(send_request)
        .and_then(reject_response)
        .and_then(parse_response)
        .tap_error([](const AppError& error) {
            std::printf("  error observed: code %d\n", error.code);
        })
        .run();
}

} // namespace

int main() {
    mx::LocalRuntime runtime;

    auto fetched = runtime.block_on(
        mx::flow(fetch())
            .map_error([](AppError error) { return EntryError{error}; })
            .run());
    if (!fetched) {
        std::printf("fetch failed unexpectedly\n");
        return 1;
    }
    std::printf("success: %s\n", fetched->c_str());

    auto recovered = runtime.block_on(
        mx::flow(fetch_recovered())
            .map_error([](AppError error) { return EntryError{error}; })
            .run());
    if (!recovered) {
        std::printf("recovery failed unexpectedly\n");
        return 1;
    }
    std::printf("recovered: %s\n", recovered->c_str());

    auto failed = runtime.block_on(
        mx::flow(fetch_failed())
            .map_error([](AppError error) { return EntryError{error}; })
            .run());
    if (failed) {
        std::printf("failure was not propagated\n");
        return 1;
    }
    std::printf("failure: code %d\n", failed.error().code);

    // Loops and branches remain ordinary coroutine bodies; explicit checks are
    // the propagation form there. Flows describe one-shot linear pipelines.
    return 0;
}
