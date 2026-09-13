cmake_minimum_required(VERSION 3.28)
project(paxosbank_cpp CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

# Warning flags for project code only; vendored headers stay untouched.
set(PB_WARNINGS -Wall -Wextra -Wpedantic -Wshadow -Wconversion)

# ---------------------------------------------------------------- core library
add_library(paxoscore STATIC
  src/common/codec.cpp
  src/common/eventloop.cpp
  src/common/net.cpp
  src/common/proc.cpp
  src/common/sha256.cpp
  src/msg/msg.cpp
  src/transport/mem.cpp
  src/transport/tcp.cpp
  src/node/replica.cpp
  src/node/checkpoint.cpp
  src/node/smallbank.cpp
  src/node/node.cpp
  src/client/client.cpp
  src/testcase/testcase.cpp
  src/driver/mem_cluster.cpp
  src/driver/proc_cluster.cpp
  src/driver/bench.cpp
  src/driver/runner.cpp
)
target_include_directories(paxoscore PUBLIC src)
target_compile_options(paxoscore PRIVATE ${PB_WARNINGS})
target_compile_definitions(paxoscore PUBLIC $<$<CONFIG:Debug>:_GLIBCXX_ASSERTIONS>)

# std::print needs stdc++exp; Winsock needs ws2_32 (linked before it).
target_link_libraries(paxoscore PUBLIC stdc++exp)
if(WIN32)
  target_link_libraries(paxoscore PUBLIC ws2_32)
endif()

find_package(Threads REQUIRED)
target_link_libraries(paxoscore PUBLIC Threads::Threads)

# Static so the binaries run without the MinGW runtime DLLs.
if(MINGW)
  target_link_options(paxoscore PUBLIC -static)
endif()

# --------------------------------------------------------------------- binary
add_executable(paxosbank_cpp src/main.cpp)
target_compile_options(paxosbank_cpp PRIVATE ${PB_WARNINGS})
target_link_libraries(paxosbank_cpp PRIVATE paxoscore)

# ---------------------------------------------------------------------- tests
enable_testing()

add_library(doctest_main STATIC test/doctest_main.cpp)
target_include_directories(doctest_main PUBLIC third_party)

add_executable(paxos_tests
  test/test_codec.cpp
  test/test_clock.cpp
  test/test_testcase.cpp
  test/test_replica.cpp
  test/test_teacher_recovery.cpp
  test/test_client.cpp
  test/test_integration.cpp
  test/test_abandoned.cpp
  test/test_checkpoint.cpp
  test/test_smallbank.cpp
  test/test_baseline.cpp
  test/test_report.cpp
  test/test_control.cpp
  test/test_smoke.cpp
)
target_include_directories(paxos_tests PRIVATE third_party test)
target_compile_options(paxos_tests PRIVATE ${PB_WARNINGS})
target_link_libraries(paxos_tests PRIVATE paxoscore doctest_main)
add_dependencies(paxos_tests paxosbank_cpp)

# The smoke test needs to find the real binary; tell it where it landed.
target_compile_definitions(paxos_tests PRIVATE
  PB_BINARY_PATH="$<TARGET_FILE:paxosbank_cpp>"
  PB_TESTS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests"
)

# Register the doctest cases as separate CTest entries, grouped by suite so a
# failure names the area rather than the whole binary.
foreach(suite codec clock testcase replica client integration abandoned checkpoint smallbank baseline report control smoke)
  add_test(NAME ${suite} COMMAND paxos_tests --test-suite=${suite} --no-skipped-summary)
  set_tests_properties(${suite} PROPERTIES TIMEOUT 300)
endforeach()
