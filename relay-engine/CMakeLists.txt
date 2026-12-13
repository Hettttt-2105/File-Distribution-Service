cmake_minimum_required(VERSION 3.20)

project(relay_engine VERSION 0.1.0 LANGUAGES CXX)

# MSYS2 GCC needs imported include paths kept as normal includes for #include_next <stdlib.h>.
set(CMAKE_NO_SYSTEM_FROM_IMPORTED ON)

find_package(OpenSSL 1.1.1 REQUIRED COMPONENTS Crypto)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(relay_engine_core
    src/common/error.cpp
    src/engine/config.cpp
    src/engine/engine.cpp
    src/storage/local_storage.cpp
    src/transfer/chunk.cpp
    src/transfer/checkpoint.cpp
    src/transfer/protocol.cpp
    src/transfer/session.cpp
    src/transport/frame.cpp
    src/transport/authentication.cpp
    src/transport/tcp_client.cpp
    src/transport/tcp_server.cpp
    src/transport/tcp_socket.cpp
)

target_include_directories(relay_engine_core
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

function(relay_enable_warnings target)
    if(MSVC)
        target_compile_options(${target} PRIVATE /W4 /permissive- /EHsc)
    elseif(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(${target} PRIVATE
            -Wall
            -Wextra
            -Wpedantic
            -Wconversion
            -Wsign-conversion
        )
    endif()
endfunction()

relay_enable_warnings(relay_engine_core)

target_link_libraries(relay_engine_core PUBLIC OpenSSL::Crypto)
if(WIN32)
    target_link_libraries(relay_engine_core PUBLIC ws2_32 advapi32)
endif()

add_executable(relay-engine src/main.cpp)
target_link_libraries(relay-engine PRIVATE relay_engine_core)
relay_enable_warnings(relay-engine)

include(CTest)

if(BUILD_TESTING)
    add_executable(relay-engine-tests tests/test_main.cpp)
    target_link_libraries(relay-engine-tests PRIVATE relay_engine_core)
    relay_enable_warnings(relay-engine-tests)

    find_package(Threads REQUIRED)
    target_link_libraries(relay-engine-tests PRIVATE Threads::Threads)

    add_test(NAME relay-engine-unit COMMAND relay-engine-tests)
    add_test(NAME relay-engine-tcp-integration COMMAND relay-engine-tests --integration)
    add_test(NAME relay-engine-version COMMAND relay-engine --version)
    set_tests_properties(relay-engine-version PROPERTIES
        PASS_REGULAR_EXPRESSION "Relay Engine 0.1.0"
    )

    add_test(NAME relay-engine-invalid-config
        COMMAND ${CMAKE_COMMAND}
            -DENGINE_EXE=$<TARGET_FILE:relay-engine>
            -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/expect_invalid_config.cmake
    )
    add_test(NAME relay-engine-service-missing-secret
        COMMAND ${CMAKE_COMMAND}
            -DENGINE_EXE=$<TARGET_FILE:relay-engine>
            -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/expect_service_missing_secret.cmake
    )
endif()
