local examples = {
    "task_basics",
    "runtime_and_scheduler",
    "timers_and_yield",
    "spawn_join_detach",
    "cancellation_and_timeout",
    "runtime_handle",
    "sync_primitives",
    "once_and_lazy",
    "oneshot_channel",
    "mpsc_channel",
    "async_chain",
    "custom_awaitable",
    "custom_scheduler",
    "structured_concurrency",
    "channels",
    "async_fs",
    "observability",
}

for _, name in ipairs(examples) do
    target("example_" .. name)
        set_kind("binary")
        set_default(false)
        add_files("example_" .. name .. ".cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
end

local posix_networking = is_plat("linux") or is_plat("macosx") or
                         is_plat("bsd") or is_plat("freebsd") or
                         is_plat("openbsd") or is_plat("netbsd")
local has_networking = posix_networking or is_plat("windows")

if has_networking then
    -- These examples use only the portable public network API.
    for _, name in ipairs({"example_tcp_echo", "example_echo_chain",
                           "example_udp_echo"}) do
        target(name)
            set_kind("binary")
            set_default(false)
            add_files(name .. ".cpp")
            add_deps("libmuxio")
            add_cxflags(muxio_no_exceptions)
    end
end

-- The network-stack demo uses Unix-domain sockets and unlink(2), so it is
-- intentionally POSIX-only.
if posix_networking then
    target("example_network_stack")
        set_kind("binary")
        set_default(false)
        add_files("example_network_stack.cpp")
        add_deps("libmuxio")
        add_cxflags(muxio_no_exceptions)
end
