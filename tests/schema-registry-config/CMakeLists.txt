# Unit test of src/schema_registry_config.* (specs/schema-registry-tls-auth.md). No network, no files.
#   cmake -S tests/schema-registry-config -B out/build/schema-registry-config -G Ninja -DCMAKE_BUILD_TYPE=Release
#   cmake --build out/build/schema-registry-config && out/build/schema-registry-config/schema_registry_config_test
cmake_minimum_required(VERSION 3.20)
project(schema_registry_config_test CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(MSVC)
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif()

set(SRC_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../../src)
add_executable(schema_registry_config_test main.cpp ${SRC_DIR}/schema_registry_config.cpp)
target_include_directories(schema_registry_config_test PRIVATE ${SRC_DIR})

if(MSVC)
    target_compile_options(schema_registry_config_test PRIVATE /utf-8 /W4)
endif()
