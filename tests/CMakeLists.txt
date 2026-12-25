# tests/CMakeLists.txt

message(STATUS "Configuring tests...")

find_package(Catch2 3 CONFIG REQUIRED)

set(TEST_SOURCES
    test_constants.cpp
    test_config.cpp
    test_error.cpp
    test_file_manager.cpp
    test_initialization_tracker.cpp
    test_lock_free_queue.cpp
    test_market_data_time_policy.cpp
    test_reconnect_tracker.cpp
    test_subscription_tracker.cpp
)

add_executable(cfmdc_tests ${TEST_SOURCES})

target_link_libraries(cfmdc_tests PRIVATE
    cfmdc_core
    Catch2::Catch2WithMain
)

cfmdc_apply_linux_clang_cxx_runtime(cfmdc_tests)

if(MSVC)
    target_compile_options(cfmdc_tests PRIVATE /W4 /permissive- /utf-8)
else()
    target_compile_options(cfmdc_tests PRIVATE -Wall -Wextra -Wpedantic)
endif()

copy_ctp_runtime_libs(cfmdc_tests)

include(Catch)
catch_discover_tests(cfmdc_tests)

message(STATUS "Tests configured successfully")
