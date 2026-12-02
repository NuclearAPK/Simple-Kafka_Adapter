# Acceptance test of specs/logging-76.md (#76): service log, log directory without a separator,
# Cyrillic log directory. Loads SimpleKafka1C like the 1C platform. Needs a plain broker and,
# for AC-2, the docker/kafka-ssl stand:
#   cmake -S tests/service-log -B out/build/service-log -G Ninja -DCMAKE_BUILD_TYPE=Release
#   cmake --build out/build/service-log
#   out/build/service-log/service_log out/build/x64-Release/SimpleKafka1C.dll 127.0.0.1:9092 --ssl 127.0.0.1:9194 docker/kafka-ssl/certs
cmake_minimum_required(VERSION 3.20)
project(service_log CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(MSVC)
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif()

set(HOST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../native-harness)

add_executable(service_log main.cpp ${HOST_DIR}/addin_host.cpp)
target_include_directories(service_log PRIVATE ${HOST_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/../../include)

if(MSVC)
    target_compile_options(service_log PRIVATE /utf-8 /W4 /wd4201)
    target_compile_definitions(service_log PRIVATE _CRT_SECURE_NO_WARNINGS NOMINMAX WIN32_LEAN_AND_MEAN)
else()
    target_link_libraries(service_log PRIVATE ${CMAKE_DL_LIBS})
endif()
