# Copyright 2026 Couchbase, Inc.
# SPDX-License-Identifier: Apache-2.0

cmake_minimum_required(VERSION 3.20)
project(journal CXX)

# Added to another project (add_subdirectory or FetchContent), only the
# library is built, with that project's settings.
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(JOURNAL_TOP_LEVEL ON)
else()
    set(JOURNAL_TOP_LEVEL OFF)
endif()

if(JOURNAL_TOP_LEVEL)
    set(CMAKE_CXX_STANDARD 20)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)
    if(NOT CMAKE_BUILD_TYPE)
        set(CMAKE_BUILD_TYPE RelWithDebInfo)
    endif()
    add_compile_options(-Wall -Werror)
endif()

find_package(Threads REQUIRED)

# Couchbase platform's CRC-32C (three-lane hardware path). Inside a Couchbase
# build, link its platform target; standalone, compile those sources from
# WAL_CB_ROOT, with the folly and gsl headers they include.
if(TARGET platform)
    add_library(journal_crc32c INTERFACE)
    target_link_libraries(journal_crc32c INTERFACE platform)
else()
    set(WAL_CB_ROOT "$ENV{HOME}/cbdev" CACHE PATH "Couchbase source checkout")
    set(WAL_PLATFORM_SRC ${WAL_CB_ROOT}/platform/src)
    add_library(journal_crc32c STATIC
        ${WAL_PLATFORM_SRC}/crc32c.cc
        ${WAL_PLATFORM_SRC}/crc32c_hw_accel.cc)
    target_include_directories(journal_crc32c PUBLIC
        ${WAL_CB_ROOT}/platform/include
        ${WAL_CB_ROOT}/build/tlm/deps/folly.exploded/include
        ${WAL_CB_ROOT}/third_party/gsl-lite/include)
    target_include_directories(journal_crc32c PRIVATE ${WAL_PLATFORM_SRC})
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
        target_compile_options(journal_crc32c PRIVATE -msse4.2)
    endif()
endif()

# The repository root is the include root: sources include "journal/journal.h"
# and "journal/util/status.h".
add_library(journal STATIC
    journal/util/common.cc
    journal/util/file/directory.cc
    journal/util/file/file_impl_default.cc
    journal/util/file/file_impl_linux.cc
    journal/util/file/file_system.cc
    journal/util/status.cc
    journal/chunk_ring.cc
    journal/format.cc
    journal/log_directory.cc
    journal/journal.cc)
target_include_directories(journal PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(journal PUBLIC Threads::Threads journal_crc32c)

if(NOT JOURNAL_TOP_LEVEL)
    return()
endif()

include(FetchContent)
FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/releases/download/v1.15.2/googletest-1.15.2.tar.gz
    URL_HASH SHA256=7b42b4d6ed48810c5362c265a17faebe90dc2373c885e5216439d37927f02926
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)
include(GoogleTest)
enable_testing()

# Fault-injecting FileSystem for tests only; never linked into the library.
add_library(journal_testutil STATIC journal/util/file/test_file.cc)
target_link_libraries(journal_testutil PUBLIC journal)

function(add_journal_test name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE journal_testutil GTest::gtest_main)
    gtest_discover_tests(${name} DISCOVERY_TIMEOUT 60)
endfunction()

add_journal_test(status_test tests/status_test.cc)
add_journal_test(file_test tests/file_test.cc)
add_journal_test(test_file_test tests/test_file_test.cc)
add_journal_test(format_test journal/tests/format_test.cc)
add_journal_test(chunk_ring_test journal/tests/chunk_ring_test.cc)
add_journal_test(log_directory_test journal/tests/log_directory_test.cc)
add_journal_test(scanner_test journal/tests/scanner_test.cc)
add_journal_test(maintenance_test journal/tests/maintenance_test.cc)
add_journal_test(journal_test journal/tests/journal_test.cc)
add_journal_test(notify_test journal/tests/notify_test.cc)
add_journal_test(replay_test journal/tests/replay_test.cc)
add_journal_test(readonly_test journal/tests/readonly_test.cc)
add_journal_test(stress_test journal/tests/stress_test.cc)
add_journal_test(crash_test journal/tests/crash_test.cc)

add_executable(journal_bench tools/journal_bench.cc)
target_link_libraries(journal_bench PRIVATE journal)
# The benchmark allocates with the platform's jemalloc, as Couchbase Server
# does, when the checkout has it built: the noprefix build replaces malloc.
find_library(WAL_JEMALLOC jemalloc_noprefix
    PATHS ${WAL_CB_ROOT}/build/tlm/deps/jemalloc_noprefix.exploded/lib
    NO_DEFAULT_PATH)
if(WAL_JEMALLOC)
    target_link_libraries(journal_bench PRIVATE ${WAL_JEMALLOC})
    message(STATUS "journal_bench uses jemalloc: ${WAL_JEMALLOC}")
endif()
add_test(NAME bench_smoke
    COMMAND journal_bench --path ${CMAKE_CURRENT_BINARY_DIR}/bench_smoke
        --threads 4 --streams 2 --size 1024 --seconds 1 --warmup-s 0
        --segment-mb 4 --chunk-kb 256 --nchunks 4 --flushers 2
        --no-dio --fdatasync --no-prewrite)
