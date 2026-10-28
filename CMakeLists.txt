cmake_minimum_required(VERSION 3.20)
project(shared_log CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()
add_compile_options(-Wall -Werror)

find_package(Threads REQUIRED)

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

# The repository root is the include root, as in magma: sources include
# "include/libmagma/status.h" and "wal/shared/format.h" verbatim.
# Couchbase platform's CRC-32C (three-lane hardware path) and the folly and
# gsl headers it includes. Override WAL_CB_ROOT for a different checkout.
set(WAL_CB_ROOT "$ENV{HOME}/cbdev" CACHE PATH "Couchbase source checkout")
set(WAL_PLATFORM_SRC ${WAL_CB_ROOT}/platform/src)
add_library(wal_platform_crc32c STATIC
    ${WAL_PLATFORM_SRC}/crc32c.cc
    ${WAL_PLATFORM_SRC}/crc32c_hw_accel.cc)
target_include_directories(wal_platform_crc32c PUBLIC
    ${WAL_CB_ROOT}/platform/include
    ${WAL_CB_ROOT}/build/tlm/deps/folly.exploded/include
    ${WAL_CB_ROOT}/third_party/gsl-lite/include)
target_include_directories(wal_platform_crc32c PRIVATE ${WAL_PLATFORM_SRC})
if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
    target_compile_options(wal_platform_crc32c PRIVATE -msse4.2)
endif()

add_library(shared_log STATIC
    util/common.cc
    util/file/directory.cc
    util/file/file_impl_default.cc
    util/file/file_impl_linux.cc
    util/file/file_system.cc
    util/status.cc
    wal/shared/chunk_ring.cc
    wal/shared/crc32c.cc
    wal/shared/format.cc
    wal/shared/log_directory.cc
    wal/shared/shared_log.cc)
target_include_directories(shared_log PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(shared_log PUBLIC Threads::Threads wal_platform_crc32c)

# Fault-injecting FileSystem for tests only; never linked into the library.
add_library(shared_log_testutil STATIC util/file/test_file.cc)
target_link_libraries(shared_log_testutil PUBLIC shared_log)

function(shared_log_test name source)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE shared_log_testutil GTest::gtest_main)
    gtest_discover_tests(${name} DISCOVERY_TIMEOUT 60)
endfunction()

shared_log_test(status_test tests/status_test.cc)
shared_log_test(file_test tests/file_test.cc)
shared_log_test(test_file_test tests/test_file_test.cc)
shared_log_test(format_test wal/shared/tests/format_test.cc)
shared_log_test(chunk_ring_test wal/shared/tests/chunk_ring_test.cc)
shared_log_test(log_directory_test wal/shared/tests/log_directory_test.cc)
shared_log_test(scanner_test wal/shared/tests/scanner_test.cc)
shared_log_test(maintenance_test wal/shared/tests/maintenance_test.cc)
shared_log_test(shared_log_test wal/shared/tests/shared_log_test.cc)
shared_log_test(notify_test wal/shared/tests/notify_test.cc)
shared_log_test(replay_test wal/shared/tests/replay_test.cc)
shared_log_test(stress_test wal/shared/tests/stress_test.cc)
shared_log_test(crash_test wal/shared/tests/crash_test.cc)

add_executable(shared_log_bench tools/shared_log_bench.cc)
target_link_libraries(shared_log_bench PRIVATE shared_log)
add_test(NAME bench_smoke
    COMMAND shared_log_bench --path ${CMAKE_CURRENT_BINARY_DIR}/bench_smoke
        --threads 4 --streams 2 --size 1024 --seconds 1 --warmup-s 0
        --segment-mb 4 --chunk-kb 256 --nchunks 4 --flushers 2
        --no-dio --fdatasync --no-prewrite)
