target("scheduler_test")
    set_kind("binary")
    set_default(false)
    add_files("scheduler.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "unit"})

target("coro_runtime_test")
    set_kind("binary")
    set_default(false)
    add_files("coro_runtime.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "unit"})

for _, sanitized in ipairs({false, true}) do
    target(sanitized and "runtime_failures_sanitize_test" or "runtime_failures_test")
        set_kind("binary")
        set_default(false)
        add_files("runtime_failures.cpp")
        add_deps("libmuxio")
        add_defines("MUXIO_TEST_FAULTS=1")
        add_cxflags(muxio_no_exceptions)
        if sanitized then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        add_tests("default", {group = sanitized and "sanitize" or "lifecycle", run_timeout = 120000})
end

for _, sanitized in ipairs({false, true}) do
    target(sanitized and "readiness_retry_sanitize_test" or "readiness_retry_test")
        set_kind("binary")
        set_default(false)
        add_files("readiness_retry.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        if sanitized then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        add_tests("default", {group = sanitized and "sanitize" or "lifecycle", run_timeout = 120000})
end

for _, sanitized in ipairs({false, true}) do
    target(sanitized and "readiness_failures_sanitize_test" or "readiness_failures_test")
        set_kind("binary")
        set_default(false)
        add_files("readiness_failures.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        if sanitized then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        add_tests("default", {group = sanitized and "sanitize" or "lifecycle", run_timeout = 120000})
end

target("readiness_retry_diagnostics_test")
    set_kind("binary")
    set_default(false)
    add_files("readiness_retry.cpp")
    add_deps("libmuxio")
    add_defines("MUXIO_DIAGNOSTICS=1")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("default", {group = "sanitize", run_timeout = 120000})

-- Keep aligned with fd_watch.cpp's stable --case selectors. The two ordering
-- probes need LocalRuntime; the other cases run on local and 1/4-worker runtimes.
local fd_watch_cases = {
    "ownership_flags",
    "writable_without_new_edge",
    "readable_level_and_rearm",
    "mask_isolation_and_any",
    "pipe_directions",
    "invalid_masks",
    "move_cleanup",
    "duplicate_wait",
    "cancellation_reuse",
    "readiness_cancel_race",
    "combined_second_wake",
    "reset_fd_reuse",
    "destruction_fd_reuse",
    "foreign_thread_reset",
    "prepared_start_reset_race",
    "duplicate_watch_registration",
    "many_socket_waits",
    "fd_alias_registration",
    "socket_alias_registration",
    "peer_shutdown_buffered",
    "timeout_composition",
    "cross_runtime",
    "runtime_teardown",
    "runtime_address_reuse",
    "runtime_reset_race",
    "stored_awaiter_lifetime",
    "poller_failure"
}
local function add_fd_watch_case_tests(group, timeout_ms)
    for _, scheduler in ipairs({"local", "1", "4"}) do
        for _, case_name in ipairs(fd_watch_cases) do
            add_tests(scheduler .. "_" .. case_name, {
                group = group,
                runargs = {"--scheduler=" .. scheduler, "--case=" .. case_name},
                run_timeout = timeout_ms
            })
        end
    end
    for _, case_name in ipairs({"cancel_before_start", "ready_wait_fairness"}) do
        add_tests("local_" .. case_name, {
            group = group,
            runargs = {"--scheduler=local", "--case=" .. case_name},
            run_timeout = timeout_ms
        })
    end
end

for _, variant in ipairs({"normal", "sanitize", "diagnostics"}) do
    target(variant == "normal" and "fd_watch_test" or "fd_watch_" .. variant .. "_test")
        set_kind("binary")
        set_default(false)
        add_files("fd_watch.cpp")
        add_headerfiles("handle_test.hpp")
        add_deps("libmuxio")
        add_defines("MUXIO_TEST_FAULTS=1")
        add_cxflags(muxio_no_exceptions)
        if variant == "diagnostics" then
            add_defines("MUXIO_DIAGNOSTICS=1")
        end
        -- Compatibility target names remain stable on Windows, where these
        -- flags are unavailable: those runs are lifecycle, not sanitizer proof.
        if variant ~= "normal" and not is_plat("windows") then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        add_fd_watch_case_tests((variant == "normal" or is_plat("windows")) and "lifecycle" or "sanitize",
                               variant == "normal" and 60000 or 120000)
end

-- Fd uses the same bounded selector/scheduler matrix on POSIX and Windows.
local fd_cases = {
    "invalid_and_unsupported",
    "native_stream_bytes",
    "cancel_buffer_lifetime",
    "close_pending_replacement",
    "foreign_thread_close",
    "move_ownership",
    "socket_io_and_close",
    "native_pipe_directions",
    "stored_awaiter_lifetime"
}
for _, variant in ipairs({"normal", "sanitize", "diagnostics"}) do
    target(variant == "normal" and "fd_test" or "fd_" .. variant .. "_test")
        set_kind("binary")
        set_default(false)
        add_files("fd.cpp")
        add_headerfiles("handle_test.hpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        if variant == "diagnostics" then
            add_defines("MUXIO_DIAGNOSTICS=1")
        end
        -- MSVC gets real ordinary/diagnostic runs, not fake ASan/UBSan claims.
        if variant ~= "normal" and not is_plat("windows") then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        for _, scheduler in ipairs({"local", "1", "4"}) do
            for _, case_name in ipairs(fd_cases) do
                add_tests(scheduler .. "_" .. case_name, {
                    group = variant == "normal" and "lifecycle" or
                            (is_plat("windows") and "lifecycle" or "sanitize"),
                    runargs = {"--scheduler=" .. scheduler, "--case=" .. case_name},
                    run_timeout = variant == "normal" and 60000 or 120000
                })
            end
        end
end

target("scheduler_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("scheduler.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_tests("sanitize", {group = "sanitize"})

target("coro_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("coro_runtime.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_tests("sanitize", {group = "sanitize"})

-- Includes positive custom-error compile contracts and requires-based negative
-- contracts; invalid forms are intentionally not separate build targets.
target("custom_result_test")
    set_kind("binary")
    set_default(false)
    add_files("custom_result.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "unit"})

target("custom_result_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("custom_result.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 120000})

target("tcp_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("tcp_io.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_tests("sanitize", {group = "sanitize"})

target("tcp_io_test")
    set_kind("binary")
    set_default(false)
    add_files("tcp_io.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "integration"})

-- Keep this list aligned with the stable --case selectors in sync_concurrency.cpp.
local sync_cases = {
    "mutex_exclusion",
    "mutex_cancel_no_lost_wait",
    "mutex_fifo_no_lost_wait",
    "mutex_no_lost_updates",
    "semaphore_permits_and_cancellation",
    "semaphore_cancel_grant_race",
    "rwlock_read_write_exclusion",
    "rwlock_cancelled_writer_does_not_block_readers",
    "event_set_reset_and_cancel",
    "once_complete_abort_and_retry",
    "lazy_single_initializer",
    "lazy_failure_retries",
    "sticky_cancel_sync_cleanup"
}

local function add_sync_case_tests(group, timeout_ms)
    for _, scheduler in ipairs({"local", "1", "4"}) do
        for _, case_name in ipairs(sync_cases) do
            add_tests(scheduler .. "_" .. case_name, {
                group = group,
                runargs = {"--scheduler=" .. scheduler, "--case=" .. case_name},
                run_timeout = timeout_ms
            })
        end
    end
end

target("sync_concurrency_test")
    set_kind("binary")
    set_default(false)
    add_files("sync_concurrency.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_sync_case_tests("sync", 60000)

target("sync_concurrency_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("sync_concurrency.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    -- UBSan must fail the process instead of merely printing diagnostics.
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_sync_case_tests("sanitize", 120000)

-- Off by default: unsupported TSan runtimes must not affect ordinary tests.
option("sync_tsan")
    set_default(false)
    set_showmenu(true)
    set_description("Enable opt-in ThreadSanitizer sync tests (requires a supported TSan runtime)")
option_end()

if has_config("sync_tsan") then
    target("sync_concurrency_tsan_test")
        set_kind("binary")
        set_default(false)
        add_files("sync_concurrency.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions, muxio_tsan_cxflags())
        add_ldflags(muxio_tsan_ldflags())
        add_runenvs("TSAN_OPTIONS", "halt_on_error=1:exitcode=66")
        add_sync_case_tests("tsan", 120000)
end

-- Keep this list aligned with the stable --case selectors in channel.cpp.
local channel_cases = {
    "send_before_receive",
    "receive_before_send",
    "sender_close_drains_then_closed",
    "receiver_close_rejects_send",
    "canceled_receive_preserves_message_for_next_recv",
    "canceled_send_before_start_drops_payload_and_closes",
    "receive_grant_cancellation_race_returns_exactly_once",
    "try_full_or_duplicate_and_empty_semantics",
    "move_only_payload_live_count_exactly_once",
    "close_send_recv_stress",
    "foreign_thread_try_send_to_active_Local_receiver"
}

local function add_channel_case_tests(group, timeout_ms)
    for _, scheduler in ipairs({"local", "1", "4"}) do
        for _, case_name in ipairs(channel_cases) do
            add_tests(scheduler .. "_" .. case_name, {
                group = group,
                runargs = {"--scheduler=" .. scheduler, "--case=" .. case_name},
                run_timeout = timeout_ms
            })
        end
    end
end

target("channel_test")
    set_kind("binary")
    set_default(false)
    add_files("channel.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_channel_case_tests("channel", 60000)

target("channel_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("channel.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_channel_case_tests("sanitize", 120000)

-- Keep this list aligned with the stable --case selectors in channel_mpsc.cpp.
local mpsc_channel_cases = {
    "fifo_buffered_ordering",
    "try_send_full_and_try_recv_empty",
    "async_backpressure_queued_senders",
    "sender_clone_drop_closure_and_drain",
    "receiver_close_wakes_senders_and_drops_buffered",
    "canceled_send_before_reservation_preserves_payload",
    "canceled_receive_before_grant_preserves_message",
    "receive_grant_cancellation_returns_message_exactly_once",
    "concurrent_producers_move_only_no_loss_duplication",
    "sender_fifo_fairness",
    "foreign_thread_try_send_active_local_receiver",
    "repeated_close_send_recv_stress",
    "moved_from_endpoint_errors",
    "capacity_edge_validation"
}

local function add_mpsc_channel_case_tests(group, timeout_ms)
    for _, scheduler in ipairs({"local", "1", "4"}) do
        for _, case_name in ipairs(mpsc_channel_cases) do
            add_tests("mpsc_" .. scheduler .. "_" .. case_name, {
                group = group,
                runargs = {"--scheduler=" .. scheduler, "--case=" .. case_name},
                run_timeout = timeout_ms
            })
        end
    end
end

target("channel_mpsc_test")
    set_kind("binary")
    set_default(false)
    add_files("channel_mpsc.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_mpsc_channel_case_tests("channel", 60000)

target("channel_mpsc_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("channel_mpsc.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_mpsc_channel_case_tests("sanitize", 120000)

target("event_lifecycle_test")
    set_kind("binary")
    set_default(false)
    add_files("event_lifecycle.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "lifecycle", run_timeout = 60000})

target("event_lifecycle_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("event_lifecycle.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 120000})

target("runtime_handle_test")
    set_kind("binary")
    set_default(false)
    add_files("runtime_handle.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "lifecycle", run_timeout = 60000})

target("runtime_handle_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("runtime_handle.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 120000})

target("task_chain_test")
    set_kind("binary")
    set_default(false)
    add_files("task_chain.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "unit", run_timeout = 60000})

target("task_chain_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("task_chain.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 120000})

target("flow_fusion_test")
    set_kind("binary")
    set_default(false)
    add_files("flow_fusion.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "unit", run_timeout = 120000})

target("flow_fusion_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("flow_fusion.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 120000})

target("combinators_test")
    set_kind("binary")
    set_default(false)
    add_files("combinators.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "concurrency", run_timeout = 120000})
    add_tests("select_factory_lifetime", {
        group = "concurrency",
        runargs = {"--case=select_factory_lifetime"},
        run_timeout = 60000
    })

target("combinators_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("combinators.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 180000})
    add_tests("select_factory_lifetime", {
        group = "sanitize",
        runargs = {"--case=select_factory_lifetime"},
        run_timeout = 60000
    })

target("join_set_test")
    set_kind("binary")
    set_default(false)
    add_files("join_set.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "concurrency", run_timeout = 120000})

target("join_set_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("join_set.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 180000})

target("cancellation_token_test")
    set_kind("binary")
    set_default(false)
    add_files("cancellation_token.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "concurrency", run_timeout = 120000})

target("cancellation_token_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("cancellation_token.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 180000})

target("channel_matrix_test")
    set_kind("binary")
    set_default(false)
    add_files("channel_matrix.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "concurrency", run_timeout = 120000})

target("channel_matrix_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("channel_matrix.cpp")
    add_deps("libmuxio")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 180000})

-- Blocking pool, multi-family networking, DNS and codecs.
local io_tests = {
    {"blocking_pool", "blocking_pool.cpp"},
    {"net_stack", "net_stack.cpp"},
    {"async_dns", "async_dns.cpp"},
    {"codecs", "codecs.cpp"},
}

for _, item in ipairs(io_tests) do
    target(item[1] .. "_test")
        set_kind("binary")
        set_default(false)
        add_files(item[2])
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        add_tests("default", {group = "io", run_timeout = 180000})
end

for _, item in ipairs(io_tests) do
    target(item[1] .. "_sanitize_test")
        set_kind("binary")
        set_default(false)
        add_files(item[2])
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
        add_ldflags(muxio_sanitize_ldflags())
        add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
        add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        add_tests("sanitize", {group = "sanitize", run_timeout = 240000})
end

-- Direct completion-backend contract (batch, link timeout, cancel).
if is_plat("linux") then
    for _, sanitized in ipairs({false, true}) do
        target(sanitized and "completion_failures_sanitize_test" or "completion_failures_test")
            set_kind("binary")
            set_default(false)
            add_files("completion_failures.cpp")
            add_deps("libmuxio")
            add_defines("MUXIO_IO_BACKEND_URING=1", "MUXIO_TEST_FAULTS=1")
            add_cxflags(muxio_no_exceptions)
            if sanitized then
                add_cxflags(muxio_sanitize_cxflags())
                add_ldflags(muxio_sanitize_ldflags())
                add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
                add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
            end
            add_tests("default", {group = sanitized and "sanitize" or "system", run_timeout = 120000})
    end

    target("io_uring_test")
        set_kind("binary")
        set_default(false)
        add_files("io_uring.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        add_tests("default", {group = "system", run_timeout = 120000})

    target("io_uring_sanitize_test")
        set_kind("binary")
        set_default(false)
        add_files("io_uring.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
        add_ldflags(muxio_sanitize_ldflags())
        add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
        add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        add_tests("sanitize", {group = "sanitize", run_timeout = 120000})
end

-- Direct kqueue driver contract. Native on macOS/BSD; on Linux the driver
-- needs a libkqueue provider and is built manually (see test/kqueue_driver.cpp).
if is_plat("macosx") or is_plat("bsd") then
    target("kqueue_driver_test")
        set_kind("binary")
        set_default(false)
        add_files("kqueue_driver.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        add_tests("default", {group = "system", run_timeout = 120000})

    target("kqueue_driver_sanitize_test")
        set_kind("binary")
        set_default(false)
        add_files("kqueue_driver.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
        add_ldflags(muxio_sanitize_ldflags())
        add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
        add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        add_tests("sanitize", {group = "sanitize", run_timeout = 120000})
end

-- Cooperative budget, runtime metrics, diagnostics and virtual time.
local observability_tests = {
    {"budget", "budget.cpp"},
    {"metrics", "metrics.cpp"},
    {"virtual_time", "virtual_time.cpp"},
}

for _, item in ipairs(observability_tests) do
    target(item[1] .. "_test")
        set_kind("binary")
        set_default(false)
        add_files(item[2])
        add_defines("MUXIO_DIAGNOSTICS=1")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        add_tests("default", {group = "observability", run_timeout = 120000})
end

for _, item in ipairs(observability_tests) do
    target(item[1] .. "_sanitize_test")
        set_kind("binary")
        set_default(false)
        add_files(item[2])
        add_defines("MUXIO_DIAGNOSTICS=1")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
        add_ldflags(muxio_sanitize_ldflags())
        add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
        add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        add_tests("sanitize", {group = "sanitize", run_timeout = 120000})
end

target("diagnostics_test")
    set_kind("binary")
    set_default(false)
    add_files("diagnostics.cpp")
    add_deps("libmuxio")
    add_defines("MUXIO_DIAGNOSTICS=1")
    add_cxflags(muxio_no_exceptions)
    add_tests("default", {group = "observability", run_timeout = 120000})

if not has_config("diagnostics") then
    for _, explicit_zero in ipairs({false, true}) do
        target(explicit_zero and "diagnostics_zero_test" or "diagnostics_disabled_test")
            set_kind("binary")
            set_default(false)
            add_files("diagnostics_disabled.cpp")
            add_deps("libmuxio")
            if explicit_zero then
                add_defines("MUXIO_DIAGNOSTICS=0")
            end
            add_cxflags(muxio_no_exceptions)
            add_tests("default", {group = "observability", run_timeout = 120000})
    end
end

target("diagnostics_sanitize_test")
    set_kind("binary")
    set_default(false)
    add_files("diagnostics.cpp")
    add_deps("libmuxio")
    add_defines("MUXIO_DIAGNOSTICS=1")
    add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
    add_ldflags(muxio_sanitize_ldflags())
    add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
    add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
    add_tests("sanitize", {group = "sanitize", run_timeout = 120000})

-- Async filesystem, signal streams and pidfd process management.
local system_tests = {
    {"fs", "fs.cpp", true},
    {"signal", "signal.cpp", not is_plat("windows")},
    {"process", "process.cpp", is_plat("linux")},
}

for _, item in ipairs(system_tests) do
    if item[3] then
        target(item[1] .. "_test")
            set_kind("binary")
            set_default(false)
            add_files(item[2])
            add_deps("libmuxio")
            add_cxflags(muxio_no_exceptions)
            add_tests("default", {group = "system", run_timeout = 180000})

        target(item[1] .. "_sanitize_test")
            set_kind("binary")
            set_default(false)
            add_files(item[2])
            add_deps("libmuxio")
            add_cxflags(muxio_no_exceptions, muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
            add_tests("sanitize", {group = "sanitize", run_timeout = 240000})
    end
end

-- Deterministic scheduler parking, queue lifetime and lane fairness regressions.
for _, sanitized in ipairs({false, true}) do
    target(sanitized and "scheduler_parking_sanitize_test" or "scheduler_parking_test")
        set_kind("binary")
        set_default(false)
        add_files("scheduler_parking.cpp")
        add_deps("libmuxio")
        add_defines("MUXIO_TEST_FAULTS=1")
        add_cxflags(muxio_no_exceptions)
        if sanitized then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        add_tests("default", {group = sanitized and "sanitize" or "lifecycle", run_timeout = 120000})
end

for _, sanitized in ipairs({false, true}) do
    target(sanitized and "scheduler_queue_sanitize_test" or "scheduler_queue_test")
        set_kind("binary")
        set_default(false)
        add_files("scheduler_queue.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        if sanitized then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        add_tests("default", {group = sanitized and "sanitize" or "lifecycle", run_timeout = 120000})
end

for _, sanitized in ipairs({false, true}) do
    target(sanitized and "scheduler_fairness_sanitize_test" or "scheduler_fairness_test")
        set_kind("binary")
        set_default(false)
        add_files("scheduler_fairness.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
        if sanitized then
            add_cxflags(muxio_sanitize_cxflags())
            add_ldflags(muxio_sanitize_ldflags())
            add_runenvs("ASAN_OPTIONS", "halt_on_error=1:abort_on_error=1")
            add_runenvs("UBSAN_OPTIONS", "halt_on_error=1:print_stacktrace=1")
        end
        add_tests("default", {group = sanitized and "sanitize" or "lifecycle", run_timeout = 120000})
end
