# Schema Registry HTTPS/auth acceptance test (specs/schema-registry-tls-auth.md): loads SimpleKafka1C
# like the 1C platform and runs it against tests/schema-registry-stub (started by the test).
# Needs Python 3 and certificates from docker/kafka-ssl/gen-certs.sh, e.g.:
#   cmake -S tests/schema-registry-tls -B out/build/schema-registry-tls -G Ninja -DCMAKE_BUILD_TYPE=Release
#   cmake --build out/build/schema-registry-tls
#   out/build/schema-registry-tls/schema_registry_tls out/build/x64-Release/SimpleKafka1C.dll . --brokers 127.0.0.1:9092
cmake_minimum_required(VERSION 3.20)
project(schema_registry_tls CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(MSVC)
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif()

# The platform-side host is shared with the native harness
set(HOST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../native-harness)

add_executable(schema_registry_tls main.cpp ${HOST_DIR}/addin_host.cpp)
target_include_directories(schema_registry_tls PRIVATE ${HOST_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/../../include)

if(MSVC)
    target_compile_options(schema_registry_tls PRIVATE /utf-8 /W4 /wd4201) # C4201: nameless unions in the 1C header types.h
    target_compile_definitions(schema_registry_tls PRIVATE _CRT_SECURE_NO_WARNINGS NOMINMAX WIN32_LEAN_AND_MEAN)
else()
    target_link_libraries(schema_registry_tls PRIVATE ${CMAKE_DL_LIBS})
endif()
