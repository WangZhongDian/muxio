add_rules("mode.debug", "mode.release")
add_rules("plugin.compile_commands.autoupdate", { outputdir = "build"})

set_languages("c++23")
set_warnings("all", "extra")

target("libmuxio")
    set_kind("headeronly")
    add_headerfiles("include/(muxio/**.hpp)")
    add_includedirs("include", {public = true})
    add_cxflags("-fno-exceptions")

includes("test/xmake.lua")
includes("examples/xmake.lua")
includes("bench/xmake.lua")
