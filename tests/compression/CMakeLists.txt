# Compression codecs test: produce and consume a message with every compression.type.
# Loads SimpleKafka1C like the 1C platform; needs a plain broker:
#   cmake -S tests/compression -B out/build/compression -G Ninja -DCMAKE_BUILD_TYPE=Release
#   cmake --build out/build/compression
#   out/build/compression/compression out/build/x64-Release/SimpleKafka1C.dll 127.0.0.1:9092
cmake_minimum_required(VERSION 3.20)
project(compression CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(MSVC)
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
endif()

set(HOST_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../native-harness)

add_executable(compression main.cpp ${HOST_DIR}/addin_host.cpp)
target_include_directories(compression PRIVATE ${HOST_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/../../include)

if(MSVC)
    target_compile_options(compression PRIVATE /utf-8 /W4 /wd4201)
    target_compile_definitions(compression PRIVATE _CRT_SECURE_NO_WARNINGS NOMINMAX WIN32_LEAN_AND_MEAN)
else()
    target_link_libraries(compression PRIVATE ${CMAKE_DL_LIBS})
endif()
