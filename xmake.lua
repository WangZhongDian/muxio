add_rules("mode.debug", "mode.release")
add_rules("plugin.compile_commands.autoupdate", { outputdir = "build"})

set_languages("c++23")
set_warnings("all", "extra")
set_version("0.1.0")

-- MSVC spells exception disablement differently and has no GCC sanitizers.
muxio_no_exceptions = is_plat("windows") and "/EHs-c-" or "-fno-exceptions"

function muxio_sanitize_cxflags()
    if is_plat("windows") then
        return {}
    end
    return {"-fsanitize=address,undefined", "-fno-sanitize-recover=all", "-fno-omit-frame-pointer"}
end

function muxio_sanitize_ldflags()
    if is_plat("windows") then
        return {}
    end
    return {"-fsanitize=address,undefined"}
end

function muxio_tsan_cxflags()
    if is_plat("windows") then
        return {}
    end
    return {"-fsanitize=thread", "-fno-sanitize-recover=thread", "-fno-omit-frame-pointer", "-g"}
end

function muxio_tsan_ldflags()
    if is_plat("windows") then
        return {}
    end
    return {"-fsanitize=thread"}
end

option("io_driver")
    set_default("epoll")
    set_values("epoll", "uring")
    set_showmenu(true)
    set_description("Linux I/O backend: epoll (readiness) or uring (completion)")
option_end()

option("diagnostics")
    set_default(false)
    set_showmenu(true)
    set_description("Compile opt-in task diagnostics, poll timing and counters")
option_end()

target("libmuxio")
    set_kind("headeronly")
    -- Includes NativeHandle PAL, Fd/FdWatch facades and selected readiness/uring/IOCP helpers.
    add_headerfiles("include/(muxio/**.hpp)")
    -- Includes pal/thread.hpp: native thread startup reports errors without exceptions.
    add_installfiles("LICENSE", {prefixdir = "share/licenses/muxio"})
    add_includedirs("include", {public = true})
    add_cxflags(muxio_no_exceptions)
    if has_config("diagnostics") then
        add_defines("MUXIO_DIAGNOSTICS=1", {public = true})
    end
    if get_config("io_driver") == "uring" then
        add_defines("MUXIO_IO_BACKEND_URING=1", {public = true})
    end
    if is_plat("windows") then
        add_defines("_WIN32_WINNT=0x0601", "NOMINMAX", "_CRT_SECURE_NO_WARNINGS",
                    "_SILENCE_CXX23_UNIX_STREAMS_DEPRECATION_WARNING", {public = true})
        add_cxflags("/utf-8", {public = true})
        add_syslinks("ws2_32", "mswsock", {public = true})
    else
        -- FreeBSD keeps pthread_create in libpthread (unlike glibc>=2.34 and Darwin).
        add_syslinks("pthread", {public = true})
    end

includes("test/xmake.lua")
includes("examples/xmake.lua")
includes("bench/xmake.lua")
