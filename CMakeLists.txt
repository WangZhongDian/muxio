cmake_minimum_required(VERSION 3.20)

project(muxio VERSION 0.1.0 LANGUAGES CXX)

add_library(muxio INTERFACE)
add_library(muxio::muxio ALIAS muxio)
set_target_properties(muxio PROPERTIES EXPORT_NAME muxio)

include(GNUInstallDirs)

target_compile_features(muxio INTERFACE cxx_std_23)
# CMake's cxx_std_23 defaults to -std=gnu++23, where glibc <sys/sysmacros.h>
# defines a `unix` macro that breaks AddressFamily::unix. Prefer strict ANSI mode.
target_compile_options(muxio INTERFACE
    $<$<COMPILE_LANG_AND_ID:CXX,GNU,Clang,AppleClang>:-std=c++23>
)
target_include_directories(muxio INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

set(MUXIO_IO_DRIVER "epoll" CACHE STRING "Linux I/O backend: epoll (readiness) or uring (completion)")
set_property(CACHE MUXIO_IO_DRIVER PROPERTY STRINGS epoll uring)
if(NOT MUXIO_IO_DRIVER STREQUAL "epoll" AND NOT MUXIO_IO_DRIVER STREQUAL "uring")
    message(FATAL_ERROR "MUXIO_IO_DRIVER must be 'epoll' or 'uring' (got '${MUXIO_IO_DRIVER}')")
endif()

option(MUXIO_DIAGNOSTICS "Compile opt-in task diagnostics, poll timing and counters" OFF)

if(MUXIO_IO_DRIVER STREQUAL "uring")
    if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
        message(FATAL_ERROR "MUXIO_IO_DRIVER=uring is only supported on Linux")
    endif()
    target_compile_definitions(muxio INTERFACE MUXIO_IO_BACKEND_URING=1)
endif()

if(MUXIO_DIAGNOSTICS)
    target_compile_definitions(muxio INTERFACE MUXIO_DIAGNOSTICS=1)
endif()

if(WIN32)
    if(MSVC)
        target_compile_options(muxio INTERFACE /utf-8)
    endif()
    target_link_libraries(muxio INTERFACE ws2_32 mswsock)
else()
    # FreeBSD keeps pthread_create in libpthread; Threads::Threads handles all POSIX variants.
    find_package(Threads REQUIRED)
    target_link_libraries(muxio INTERFACE Threads::Threads)
endif()

# Do not install Muxio headers/targets into a parent project's install tree when
# pulled in via FetchContent or add_subdirectory unless explicitly requested.
set(MUXIO_ENABLE_INSTALL_DEFAULT OFF)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(MUXIO_ENABLE_INSTALL_DEFAULT ON)
endif()
option(MUXIO_ENABLE_INSTALL "Install Muxio headers, license and CMake package config"
       ${MUXIO_ENABLE_INSTALL_DEFAULT})
unset(MUXIO_ENABLE_INSTALL_DEFAULT)

if(MUXIO_ENABLE_INSTALL)
    include(CMakePackageConfigHelpers)

    install(TARGETS muxio EXPORT muxioTargets)
    install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
            FILES_MATCHING PATTERN "*.hpp")
    install(FILES LICENSE DESTINATION ${CMAKE_INSTALL_DATADIR}/licenses/muxio)
    install(EXPORT muxioTargets
            FILE muxioTargets.cmake
            NAMESPACE muxio::
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/muxio)

    configure_package_config_file(
        ${CMAKE_CURRENT_SOURCE_DIR}/cmake/muxioConfig.cmake.in
        ${CMAKE_CURRENT_BINARY_DIR}/muxioConfig.cmake
        INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/muxio
    )
    write_basic_package_version_file(
        ${CMAKE_CURRENT_BINARY_DIR}/muxioConfigVersion.cmake
        VERSION ${PROJECT_VERSION}
        COMPATIBILITY SameMajorVersion
        ARCH_INDEPENDENT
    )
    install(FILES
            ${CMAKE_CURRENT_BINARY_DIR}/muxioConfig.cmake
            ${CMAKE_CURRENT_BINARY_DIR}/muxioConfigVersion.cmake
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/muxio)
endif()
