local benches = {
    {"muxio_bench", "bench_poll.cpp"},
    {"muxio_bench_chain", "bench_chain.cpp"},
    {"muxio_bench_memory", "bench_memory.cpp"},
    {"muxio_bench_sched", "bench_sched.cpp"},
    {"muxio_bench_timer", "bench_timer.cpp"},
    {"muxio_bench_sync", "bench_sync.cpp"},
    {"muxio_bench_channel", "bench_channel.cpp"},
}

for _, item in ipairs(benches) do
    target(item[1])
        set_kind("binary")
        set_default(false)
        add_files(item[2])
        add_deps("libmuxio")
        set_optimize("fastest")
        add_cxflags(muxio_no_exceptions)
        if item[1] == "muxio_bench_memory" and is_plat("windows") then
            add_syslinks("psapi")
        end
end

if is_plat("linux") then
    target("muxio_bench_io")
        set_kind("binary")
        set_default(false)
        add_files("bench_io.cpp")
        add_deps("libmuxio")
        set_optimize("fastest")
        add_cxflags(muxio_no_exceptions)

    target("muxio_bench_tcp_stress")
        set_kind("binary")
        set_default(false)
        add_files("bench_tcp_stress.cpp")
        add_deps("libmuxio")
        set_optimize("fastest")
        add_cxflags(muxio_no_exceptions)
end
