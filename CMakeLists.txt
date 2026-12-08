cmake_minimum_required(VERSION 3.15)

project(
    Binance_sbe_market_data
    VERSION 0.1.0
    LANGUAGES CXX
)

include(CTest)

# Set a default build type to 'Debug' if none is specified
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(
        CMAKE_BUILD_TYPE "Debug"
        CACHE STRING "Choose the type of build."
        FORCE
    )

    set_property(
        CACHE CMAKE_BUILD_TYPE
        PROPERTY STRINGS
            Debug
            Release
            RelWithDebInfo
            MinSizeRel
    )
endif()

set(CMAKE_CXX_EXTENSIONS OFF)   # Disables compiler-specific extensions
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ------------------------------------------------------------------------------
# Dependencies
# ------------------------------------------------------------------------------

find_package(Threads REQUIRED)
find_package(Boost REQUIRED)
find_package(OpenSSL REQUIRED)


# ------------------------------------------------------------------------------
# Shared build settings
# ------------------------------------------------------------------------------

add_library(md_project_options INTERFACE)

target_compile_features(
    md_project_options
    INTERFACE
        cxx_std_20
)


# Compiling: Transalting .cpp text files into raw machine code (object files)
add_library(md_project_warnings INTERFACE)

target_compile_options(
    md_project_warnings
    INTERFACE
        $<$<CXX_COMPILER_ID:GNU,Clang,AppleClang>:
            -Wall
            -Wextra
            -Wpedantic
            #-fsanitize=thread
            #-fno-omit-frame-pointer
            #-g
        >

        $<$<CXX_COMPILER_ID:MSVC>:
            /W4
            /permissive-
        >
)


# ------------------------------------------------------------------------------
# Project headers
# ------------------------------------------------------------------------------

add_library(md_headers INTERFACE)
add_library(md::headers ALIAS md_headers)

target_include_directories(
    md_headers
    INTERFACE
        $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
)

# Treat generated SBE code as third-party code so its warnings do not become
# project warnings.
target_include_directories(
    md_headers
    SYSTEM INTERFACE
        $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/external/binance_sbe/generated>
)

target_link_libraries(
    md_headers
    INTERFACE
        md_project_options
)


# ------------------------------------------------------------------------------
# Recording library
# ------------------------------------------------------------------------------

add_library(
    md_recording
    STATIC
        src/recording/frame_recorder.cpp
        src/recording/frame_reader.cpp
)

add_library(md::recording ALIAS md_recording)

target_link_libraries(
    md_recording
    PUBLIC
        md::headers

    PRIVATE
        md_project_warnings
)


# ------------------------------------------------------------------------------
# Network library
# ------------------------------------------------------------------------------

add_library(
    md_network
    STATIC
        src/network/binance_sbe_websocket.cpp
        src/network/binance_sbe_depth_snapshot_client.cpp
)

add_library(md::network ALIAS md_network)

target_link_libraries(
    md_network
    PUBLIC
        md::headers
        Boost::headers

    PRIVATE
        md_project_warnings
        OpenSSL::SSL
        OpenSSL::Crypto
        Threads::Threads
)


# --------------
# Applications |
# --------------

# main
add_executable(
    md_live
    app/live_main.cpp
    src/decoder/binance_sbe_depth_snapshot_decoder.cpp
    src/market_data/depth_synchronizer.cpp
    src/market_data/order_book.cpp
)

target_link_libraries(
    md_live
    PRIVATE
        md::network
        md::recording
        md::headers
        md_project_warnings
        Threads::Threads
)


# market data replay
add_executable(
    md_replay
    app/replay_main.cpp
)

target_link_libraries(
    md_replay
    PRIVATE
        md::recording
        md::headers
        md_project_warnings
)

# Depth Snapshot
add_executable(
    md_snapshot 
    app/snapshot_main.cpp
    src/decoder/binance_sbe_depth_snapshot_decoder.cpp
)

target_link_libraries(
    md_snapshot
    PRIVATE
        md::network
        md::headers
        md_project_warnings
        OpenSSL::SSL
        OpenSSL::Crypto
        Threads::Threads
)

# Linking: Stitching all object files together with background system libraries to create the final, runnable .exe
# target_link_options(md_live PRIVATE
#   -fsanitize=thread
# )


# ------------------------------------------------------------------------------
# Tests
# ------------------------------------------------------------------------------

if(BUILD_TESTING)

# spsc ring buffer test
    add_executable(
        spsc_ring_buffer_test
        tests/spsc_ring_buffer_test.cpp
    )

    target_link_libraries(
        spsc_ring_buffer_test
        PRIVATE
            md::headers
            md_project_warnings
            Threads::Threads
    )

    add_test(
        NAME spsc_ring_buffer_test
        COMMAND spsc_ring_buffer_test
    )

# frame recording test
    add_executable(
        frame_recording_test
        tests/frame_recording_test.cpp
    )

    target_link_libraries(
        frame_recording_test
        PRIVATE
            md::recording
            md_project_warnings
    )

    add_test(
        NAME frame_recording_test
        COMMAND frame_recording_test
    )

# Binance SBE decoder test
    add_executable(
        binance_sbe_decoder_test
        tests/binance_sbe_decoder_test.cpp
    )

    target_link_libraries(
        binance_sbe_decoder_test
        PRIVATE
            md::headers
            md_project_warnings
    )

    add_test(
        NAME binance_sbe_decoder_test
        COMMAND binance_sbe_decoder_test
    )

# Sequence validator test
    add_executable(
        sequence_validator_test
        tests/sequence_validator_test.cpp
    )

    target_link_libraries(
        sequence_validator_test
        PRIVATE
            md::headers
            md_project_warnings
    )

    add_test(
        NAME sequence_validator_test
        COMMAND sequence_validator_test
    )

# Depth snapshot model test
    add_executable(
        depth_snapshot_test
        tests/depth_snapshot_test.cpp
    )

    target_link_libraries(
        depth_snapshot_test
        PRIVATE
            md::headers
            md_project_warnings
    )

    add_test(
        NAME depth_snapshot_test
        COMMAND depth_snapshot_test
    )
    
# Depth snapshot decoder test
    add_executable(
        depth_snapshot_decoder_test
        tests/depth_snapshot_decoder_test.cpp
        src/decoder/binance_sbe_depth_snapshot_decoder.cpp
    )

    target_link_libraries(
        depth_snapshot_decoder_test
        PRIVATE
            md::headers
            md_project_warnings
    )

    add_test(
        NAME depth_snapshot_decoder_test
        COMMAND depth_snapshot_decoder_test
    )

# Depth synchronizer test
    add_executable(
        depth_synchronizer_test
        tests/depth_synchronizer_test.cpp
        src/market_data/depth_synchronizer.cpp
    )

    target_link_libraries(
        depth_synchronizer_test
        PRIVATE
            md::headers
            md_project_warnings
    )

    add_test(
        NAME depth_synchronizer_test
        COMMAND depth_synchronizer_test
    )
    
# Snapshot mailbox test
    add_executable(
        snapshot_mailbox_test
        tests/snapshot_mailbox_test.cpp
    )

    target_link_libraries(
        snapshot_mailbox_test
        PRIVATE
            md::headers
            md_project_warnings
            Threads::Threads
    )

    add_test(
        NAME snapshot_mailbox_test
        COMMAND snapshot_mailbox_test
    )

# Depth snapshot client local HTTPS regression test
    add_executable(
        depth_snapshot_client_test
        tests/depth_snapshot_client_test.cpp
    )

    target_compile_definitions(
        depth_snapshot_client_test
        PRIVATE
            MD_TEST_CERT_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/certs"
    )

    target_link_libraries(
        depth_snapshot_client_test
        PRIVATE
            md::network
            md_project_warnings
            OpenSSL::SSL
            OpenSSL::Crypto
            Threads::Threads
    )

    add_test(
        NAME depth_snapshot_client_test
        COMMAND depth_snapshot_client_test
    )

    set_tests_properties(
        depth_snapshot_client_test
        PROPERTIES
            TIMEOUT 15
    )

# Binance SBE WebSocket local WSS regression test
    add_executable(
        binance_sbe_websocket_test
        tests/binance_sbe_websocket_test.cpp
    )

    target_compile_definitions(
        binance_sbe_websocket_test
        PRIVATE
            MD_TEST_CERT_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/certs"
    )

    target_link_libraries(
        binance_sbe_websocket_test
        PRIVATE
            md::network
            md_project_warnings
            OpenSSL::SSL
            OpenSSL::Crypto
            Threads::Threads
    )

    add_test(
        NAME binance_sbe_websocket_test
        COMMAND binance_sbe_websocket_test
    )

    set_tests_properties(
        binance_sbe_websocket_test
        PROPERTIES
            TIMEOUT 15
    )

# Order book unit test
    add_executable(
        order_book_test
        tests/order_book_test.cpp
        src/market_data/depth_synchronizer.cpp
        src/market_data/order_book.cpp
    )

    target_link_libraries(
        order_book_test
        PRIVATE
            md::headers
            md_project_warnings
    )

    add_test(
        NAME order_book_test
        COMMAND order_book_test
    )
endif()