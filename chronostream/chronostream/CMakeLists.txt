cmake_minimum_required(VERSION 3.25)
project(chronostream VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(CHRONO_SANITIZE "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(CHRONO_BUILD_TESTS "Build unit and integration tests" ON)
option(CHRONO_BUILD_BENCH "Build micro-benchmarks" ON)
# Target CPU level. x86-64-v3 (AVX2, Haswell 2013+) lets simdjson use its SIMD kernels.
# Empty means the compiler default (portable, slower JSON parsing).
set(CHRONO_MARCH "" CACHE STRING "Value for -march (e.g. x86-64-v3, native); empty = compiler default")
if(CHRONO_MARCH)
  add_compile_options(-march=${CHRONO_MARCH})
endif()

# ---------------------------------------------------------------- dependencies
find_package(PkgConfig REQUIRED)
pkg_check_modules(RDKAFKA REQUIRED IMPORTED_TARGET rdkafka++)
pkg_check_modules(HTTPLIB REQUIRED IMPORTED_TARGET cpp-httplib)
pkg_check_modules(RDKAFKA_C REQUIRED IMPORTED_TARGET rdkafka)
find_package(RocksDB CONFIG REQUIRED)
find_package(simdjson CONFIG REQUIRED)
find_package(fmt CONFIG REQUIRED)
find_package(spdlog CONFIG REQUIRED)
find_package(CLI11 CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------- warnings
add_library(chrono_warnings INTERFACE)
target_compile_options(chrono_warnings INTERFACE
  -Wall -Wextra -Wpedantic -Werror
  -Wshadow -Wconversion -Wsign-conversion -Wold-style-cast
  -Wnon-virtual-dtor -Woverloaded-virtual -Wnull-dereference
  -Wdouble-promotion -Wimplicit-fallthrough)

if(CHRONO_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=all)
  add_link_options(-fsanitize=address,undefined)
endif()

configure_file(src/chronostream/build_info.hpp.in ${CMAKE_BINARY_DIR}/generated/chronostream/build_info.hpp @ONLY)

# ---------------------------------------------------------------- core library
add_library(chronostream_core
  src/chronostream/version.cpp
  src/chronostream/event.cpp
  src/chronostream/json_codec.cpp
  src/chronostream/loadgen/generator.cpp
  src/chronostream/kafka/producer.cpp
  src/chronostream/kafka/consumer.cpp
  src/chronostream/kafka/admin.cpp
  src/chronostream/storage/keys.cpp
  src/chronostream/storage/value_codec.cpp
  src/chronostream/storage/log_store.cpp
  src/chronostream/metrics/ddsketch.cpp
  src/chronostream/metrics/window.cpp
  src/chronostream/metrics/aggregator.cpp
  src/chronostream/metrics/detector.cpp
  src/chronostream/metrics/pipeline.cpp
  src/chronostream/obs/registry.cpp
  src/chronostream/api/query_api.cpp
  src/chronostream/replay/replay.cpp)
target_include_directories(chronostream_core PUBLIC src ${CMAKE_BINARY_DIR}/generated)
target_link_libraries(chronostream_core
  PUBLIC fmt::fmt spdlog::spdlog Threads::Threads PkgConfig::RDKAFKA PkgConfig::RDKAFKA_C PkgConfig::HTTPLIB
  PRIVATE simdjson::simdjson RocksDB::rocksdb-shared nlohmann_json::nlohmann_json chrono_warnings)

# ---------------------------------------------------------------- apps
add_executable(chronostreamd apps/chronostreamd/main.cpp)
target_link_libraries(chronostreamd PRIVATE chronostream_core CLI11::CLI11 chrono_warnings)

add_executable(chrono-query apps/chrono-query/main.cpp)
target_link_libraries(chrono-query PRIVATE chronostream_core CLI11::CLI11 chrono_warnings)

add_executable(chrono-replay apps/chrono-replay/main.cpp)
target_link_libraries(chrono-replay PRIVATE chronostream_core CLI11::CLI11 chrono_warnings)

add_executable(chrono-loadgen apps/chrono-loadgen/main.cpp)
target_link_libraries(chrono-loadgen PRIVATE chronostream_core CLI11::CLI11 chrono_warnings)

# ---------------------------------------------------------------- tests
if(CHRONO_BUILD_TESTS)
  enable_testing()
  find_package(GTest CONFIG REQUIRED)
  add_executable(chronostream_tests
    tests/test_version.cpp
    tests/test_json_codec.cpp
    tests/test_generator.cpp
    tests/test_kafka_roundtrip.cpp
    tests/test_storage_codecs.cpp
    tests/test_log_store.cpp
    tests/test_ddsketch.cpp
    tests/test_aggregator.cpp
    tests/test_metrics_store.cpp
    tests/test_detector.cpp
    tests/test_api.cpp
    tests/test_replay.cpp
    tests/test_generator_cascade.cpp)
  target_link_libraries(chronostream_tests PRIVATE chronostream_core GTest::gtest_main chrono_warnings)
  include(GoogleTest)
  gtest_discover_tests(chronostream_tests DISCOVERY_TIMEOUT 30)
endif()

# ---------------------------------------------------------------- benchmarks
if(CHRONO_BUILD_BENCH)
  find_package(benchmark CONFIG REQUIRED)
  add_executable(chronostream_bench bench/bench_main.cpp bench/bench_storage.cpp bench/bench_metrics.cpp)
  target_link_libraries(chronostream_bench PRIVATE chronostream_core benchmark::benchmark_main chrono_warnings)
endif()
