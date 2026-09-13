cmake_minimum_required(VERSION 3.25)
project(shardbank_cpp LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_C_STANDARD 11)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

# ---------------------------------------------------------------- warnings --
# Project code only; the vendored C is compiled without them.
set(PROJECT_WARNINGS -Wall -Wextra -Wpedantic -Wshadow -Wconversion)

# ------------------------------------------------------------- third party --
# SQLite is a single 9 MB translation unit and takes about a minute to
# compile, so it is a static library of its own that is built once.
add_library(sqlite3 STATIC third_party/sqlite/sqlite3.c)
target_include_directories(sqlite3 PUBLIC third_party/sqlite)
# The amalgamation trips one GCC 16 false positive; it is vendored code.
target_compile_options(sqlite3 PRIVATE -Wno-stringop-overread)
target_compile_definitions(sqlite3 PRIVATE
  SQLITE_THREADSAFE=1
  SQLITE_OMIT_LOAD_EXTENSION
  SQLITE_DEFAULT_MEMSTATUS=0
  SQLITE_DQS=0)

add_library(doctest INTERFACE)
target_include_directories(doctest INTERFACE third_party/doctest)

# -------------------------------------------------------------- core library
add_library(shardbank_core STATIC
  src/common/net.cpp
  src/common/proc.cpp
  src/msg/msg.cpp
  src/store/store.cpp
  src/transport/transport.cpp
  src/node/node.cpp
  src/node/durable.cpp
  src/node/paxos.cpp
  src/node/exec.cpp
  src/node/twopc.cpp
  src/client/client.cpp
  src/testcase/testcase.cpp
  src/bench/bench.cpp
  src/reshard/reshard.cpp
  src/driver/driver.cpp
  src/driver/move.cpp
  src/driver/repl.cpp
  src/driver/inproc.cpp)
target_include_directories(shardbank_core PUBLIC src)
target_compile_options(shardbank_core PRIVATE ${PROJECT_WARNINGS})
target_compile_definitions(shardbank_core PRIVATE $<$<CONFIG:Debug>:_GLIBCXX_ASSERTIONS>)
target_link_libraries(shardbank_core PUBLIC sqlite3)
if(WIN32)
  target_link_libraries(shardbank_core PUBLIC ws2_32)
endif()
find_package(Threads REQUIRED)
target_link_libraries(shardbank_core PUBLIC Threads::Threads)

# --------------------------------------------------------------- executable
add_executable(shardbank src/main.cpp)
set_target_properties(shardbank PROPERTIES OUTPUT_NAME shardbank_cpp)
target_compile_options(shardbank PRIVATE ${PROJECT_WARNINGS})
# std::print needs stdc++exp, and it must be linked before ws2_32.
target_link_libraries(shardbank PRIVATE shardbank_core stdc++exp)
target_link_options(shardbank PRIVATE -static)

# --------------------------------------------------------------------- tests
enable_testing()
add_executable(shardbank_tests
  test/test_main.cpp
  test/test_codec.cpp
  test/test_msg.cpp
  test/test_testcase.cpp
  test/test_store.cpp
  test/test_storage_fault.cpp
  test/test_durable.cpp
  test/test_transport.cpp
  test/test_bench.cpp
  test/test_bench_bounds.cpp
  test/test_move.cpp
  test/test_reshard.cpp
  test/test_node.cpp
  test/test_protocol_regression.cpp
  test/test_system.cpp
  test/test_report.cpp
  test/test_report_catchup.cpp
  test/test_recovery.cpp
  test/test_catchup.cpp
  test/test_indoubt.cpp
  test/test_consistency.cpp
  test/test_baseline.cpp
  test/test_process.cpp)
target_compile_options(shardbank_tests PRIVATE ${PROJECT_WARNINGS})
target_compile_definitions(shardbank_tests PRIVATE
  SHARDBANK_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  SHARDBANK_BINARY_DIR="${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(shardbank_tests PRIVATE shardbank_core doctest stdc++exp)
target_link_options(shardbank_tests PRIVATE -static)
add_dependencies(shardbank_tests shardbank)

add_test(NAME unit COMMAND shardbank_tests --test-suite=unit)
add_test(NAME system COMMAND shardbank_tests --test-suite=system)
add_test(NAME process COMMAND shardbank_tests --test-suite=process)
add_test(NAME durable COMMAND shardbank_tests --test-suite=durable)
# The baseline comparison replays whole test files with the production
# timers, so it is a test of its own rather than part of the system suite.
add_test(NAME baseline COMMAND shardbank_tests --test-suite=baseline)
set_tests_properties(unit PROPERTIES TIMEOUT 300)
set_tests_properties(system PROPERTIES TIMEOUT 1800)
set_tests_properties(process PROPERTIES TIMEOUT 600)
set_tests_properties(durable PROPERTIES TIMEOUT 600)
set_tests_properties(baseline PROPERTIES TIMEOUT 1800)
