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
}

for _, name in ipairs(examples) do
    target("example_" .. name)
        set_kind("binary")
        set_default(false)
        add_files("example_" .. name .. ".cpp")
        add_deps("libmuxio")
        add_cxflags("-fno-exceptions")
end

if is_plat("linux") then
    target("example_tcp_echo")
        set_kind("binary")
        set_default(false)
        add_files("example_tcp_echo.cpp")
        add_deps("libmuxio")
        add_cxflags("-fno-exceptions")

    target("example_echo_chain")
        set_kind("binary")
        set_default(false)
        add_files("example_echo_chain.cpp")
        add_deps("libmuxio")
        add_cxflags("-fno-exceptions")

    target("example_network_stack")
        set_kind("binary")
        set_default(false)
        add_files("example_network_stack.cpp")
        add_deps("libmuxio")
        add_cxflags("-fno-exceptions")

    target("example_udp_echo")
        set_kind("binary")
        set_default(false)
        add_files("example_udp_echo.cpp")
        add_deps("libmuxio")
        add_cxflags("-fno-exceptions")
end
