cmake_minimum_required(VERSION 3.20)
project(flint CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(FLINT_SANITIZE "Build with ASan+UBSan" OFF)
option(FLINT_TSAN "Build with ThreadSanitizer" OFF)
set(FLINT_ARCH "x86-64-v3" CACHE STRING "-march target (x86-64-v2 for old CPUs, native for benchmarks)")

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion -march=${FLINT_ARCH})
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")
if(FLINT_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()
if(FLINT_TSAN)
  add_compile_options(-fsanitize=thread)
  add_link_options(-fsanitize=thread)
endif()

find_package(Threads REQUIRED)

add_library(flint_core src/journal.cpp)
target_include_directories(flint_core PUBLIC include)
target_link_libraries(flint_core PUBLIC Threads::Threads)

add_executable(flint-engine src/main.cpp src/server.cpp)
target_include_directories(flint-engine PRIVATE src)
target_link_libraries(flint-engine PRIVATE flint_core)

include(CTest)
if(BUILD_TESTING)
  find_package(GTest REQUIRED)
  add_executable(flint-tests
    tests/test_bitmap.cpp
    tests/test_histogram.cpp
    tests/test_spsc.cpp
    tests/test_order_book.cpp
    tests/test_reference.cpp
    tests/test_engine.cpp
    tests/test_journal.cpp)
  target_link_libraries(flint-tests PRIVATE flint_core GTest::gtest_main)
  include(GoogleTest)
  gtest_discover_tests(flint-tests)
endif()

option(FLINT_BENCH "Build benchmarks" ON)
if(FLINT_BENCH)
  find_package(benchmark QUIET)
  if(benchmark_FOUND)
    add_executable(flint-microbench bench/microbench.cpp)
    target_link_libraries(flint-microbench PRIVATE flint_core benchmark::benchmark_main)
  endif()
  add_executable(flint-bench bench/replay_bench.cpp)
  target_link_libraries(flint-bench PRIVATE flint_core)
endif()
