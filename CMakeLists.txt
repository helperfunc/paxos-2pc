cmake_minimum_required(VERSION 3.25)
project(pbftbank_cpp LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_C_STANDARD 99)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

# Warning flags apply to project code only, never to the vendored C.
set(PROJECT_WARNINGS -Wall -Wextra -Wpedantic -Wshadow -Wconversion)

# ---------------------------------------------------------------------------
# Vendored third-party code (see README, section "Third-party code")
# ---------------------------------------------------------------------------

add_library(monocypher STATIC
  third_party/monocypher/monocypher.c
  third_party/monocypher/monocypher-ed25519.c)
target_include_directories(monocypher PUBLIC third_party/monocypher)

# libtommath 1.3.0 (Unlicense / public domain): the multi-precision arithmetic
# behind Shoup's threshold RSA signatures in src/tsig. It is compiled as C with
# the project's warning flags deliberately absent, and its headers are a SYSTEM
# include so nothing it declares reaches the project's warning-free bar.
file(GLOB LIBTOMMATH_SOURCES CONFIGURE_DEPENDS third_party/libtommath/*.c)
add_library(libtommath STATIC ${LIBTOMMATH_SOURCES})
target_include_directories(libtommath SYSTEM PUBLIC third_party/libtommath)
target_compile_options(libtommath PRIVATE -w)

# doctest is header only. It is a SYSTEM include so its own warnings never
# reach the project's warning-free bar.
add_library(doctest INTERFACE)
target_include_directories(doctest SYSTEM INTERFACE third_party/doctest)

# ---------------------------------------------------------------------------
# The replica, client, driver and support code
# ---------------------------------------------------------------------------

add_library(pbft_core STATIC
  src/common/codec.cpp
  src/common/hash.cpp
  src/common/loop.cpp
  src/common/net.cpp
  src/common/proc.cpp
  src/tsig/bignum.cpp
  src/tsig/tsig.cpp
  src/msg/msg.cpp
  src/msg/control.cpp
  src/keys/keys.cpp
  src/transport/mem.cpp
  src/transport/tcp.cpp
  src/node/node.cpp
  src/node/checkpoint.cpp
  src/node/fastpath.cpp
  src/node/fast_recovery.cpp
  src/node/window.cpp
  src/node/threshold.cpp
  src/node/smallbank.cpp
  src/bench/bench.cpp
  src/driver/bench.cpp
  src/node/print.cpp
  src/client/client.cpp
  src/testcase/testcase.cpp
  src/driver/cluster.cpp
  src/driver/driver.cpp)
target_include_directories(pbft_core PUBLIC src)
target_link_libraries(pbft_core PUBLIC monocypher libtommath)
target_compile_options(pbft_core PRIVATE ${PROJECT_WARNINGS})
target_compile_definitions(pbft_core PUBLIC $<$<CONFIG:Debug>:_GLIBCXX_ASSERTIONS>)
if(WIN32)
  # std::print needs stdc++exp, and it has to come before ws2_32.
  target_link_libraries(pbft_core PUBLIC stdc++exp ws2_32)
else()
  target_link_libraries(pbft_core PUBLIC stdc++exp pthread)
endif()

add_executable(pbftbank_cpp src/main.cpp)
target_link_libraries(pbftbank_cpp PRIVATE pbft_core)
target_compile_options(pbftbank_cpp PRIVATE ${PROJECT_WARNINGS})

# Static so the binary runs without the MinGW runtime DLLs.
if(MINGW)
  target_link_options(pbftbank_cpp PRIVATE -static)
endif()

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

enable_testing()

add_executable(pbft_tests
  test/test_main.cpp
  test/test_codec.cpp
  test/test_timing.cpp
  test/test_keys.cpp
  test/test_testcase.cpp
  test/test_node.cpp
  test/test_retry.cpp
  test/test_baseline.cpp
  test/test_report.cpp
  test/test_checkpoint.cpp
  test/test_checkpoint_recovery.cpp
  test/test_fastpath.cpp
  test/test_fast_recovery.cpp
  test/test_protocol_validation.cpp
  test/test_tsig.cpp
  test/test_threshold.cpp
  test/test_bench.cpp
  test/test_flush.cpp
  test/test_integration.cpp
  test/test_viewchange.cpp
  test/test_process.cpp)
target_link_libraries(pbft_tests PRIVATE pbft_core doctest)
target_compile_options(pbft_tests PRIVATE ${PROJECT_WARNINGS})
target_compile_definitions(pbft_tests PRIVATE
  PBFT_PROJECT_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  PBFT_BINARY="$<TARGET_FILE:pbftbank_cpp>")
add_dependencies(pbft_tests pbftbank_cpp)
if(MINGW)
  target_link_options(pbft_tests PRIVATE -static)
endif()

# The unit and protocol suites are quick; the two that replay whole CSV files
# and the one that spawns real processes get their own, longer, budgets.
add_test(NAME unit COMMAND pbft_tests --test-suite=unit)
add_test(NAME protocol COMMAND pbft_tests --test-suite=protocol)
add_test(NAME retry COMMAND pbft_tests --test-suite=retry)
add_test(NAME flush COMMAND pbft_tests --test-suite=flush)
add_test(NAME integration COMMAND pbft_tests --test-suite=integration)
add_test(NAME viewchange COMMAND pbft_tests --test-suite=viewchange)
add_test(NAME baseline COMMAND pbft_tests --test-suite=baseline)
add_test(NAME report COMMAND pbft_tests --test-suite=report)
add_test(NAME checkpoint COMMAND pbft_tests --test-suite=checkpoint)
add_test(NAME checkpoint_recovery COMMAND pbft_tests --test-suite=checkpoint_recovery)
add_test(NAME fastpath COMMAND pbft_tests --test-suite=fastpath)
add_test(NAME fast_recovery COMMAND pbft_tests --test-suite=fast_recovery)
add_test(NAME tsig COMMAND pbft_tests --test-suite=tsig)
add_test(NAME threshold COMMAND pbft_tests --test-suite=threshold)
add_test(NAME bench COMMAND pbft_tests --test-suite=bench)
add_test(NAME process COMMAND pbft_tests --test-suite=process)
set_tests_properties(unit protocol retry PROPERTIES TIMEOUT 120)
set_tests_properties(tsig threshold bench PROPERTIES TIMEOUT 900)
set_tests_properties(flush report PROPERTIES TIMEOUT 300)
set_tests_properties(integration viewchange baseline checkpoint checkpoint_recovery fastpath fast_recovery PROPERTIES TIMEOUT 900)
set_tests_properties(process PROPERTIES TIMEOUT 600)
