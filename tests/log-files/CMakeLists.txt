# Unit test of src/log_files.* (specs/logging-76.md, R1-R4). Writes into a temporary directory.
#   cmake -S tests/log-files -B out/build/log-files -G Ninja -DCMAKE_BUILD_TYPE=Release
#   cmake --build out/build/log-files && out/build/log-files/log_files_test
cmake_minimum_required(VERSION 3.20)
project(log_files_test CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(MSVC)
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif()

set(SRC_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../../src)
add_executable(log_files_test main.cpp ${SRC_DIR}/log_files.cpp)
target_include_directories(log_files_test PRIVATE ${SRC_DIR})

if(MSVC)
    target_compile_options(log_files_test PRIVATE /utf-8 /W4)
endif()
