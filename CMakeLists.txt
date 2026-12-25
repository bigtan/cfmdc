cmake_minimum_required(VERSION 3.31)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake")

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    if(NOT DEFINED CMAKE_C_COMPILER AND "$ENV{CC}" STREQUAL "")
        set(CMAKE_C_COMPILER clang CACHE STRING "C compiler")
    endif()
    if(NOT DEFINED CMAKE_CXX_COMPILER AND "$ENV{CXX}" STREQUAL "")
        set(CMAKE_CXX_COMPILER clang++ CACHE STRING "C++ compiler")
    endif()
endif()

if(NOT DEFINED VCPKG_TARGET_TRIPLET)
    if(WIN32)
        set(VCPKG_TARGET_TRIPLET "x64-windows-static" CACHE STRING "vcpkg triplet")
    elseif(UNIX AND NOT APPLE)
        set(VCPKG_TARGET_TRIPLET "x64-linux" CACHE STRING "vcpkg triplet")
    endif()
    message(STATUS "Using vcpkg triplet: ${VCPKG_TARGET_TRIPLET}")
endif()

include(FindVCPKG)

set(CFMDC_PROJECT_VERSION "0.2.0")
option(CFMDC_BUILD_TESTS "Build unit tests" ON)
if(CFMDC_BUILD_TESTS)
    list(APPEND VCPKG_MANIFEST_FEATURES tests)
endif()

project(cfmdc VERSION ${CFMDC_PROJECT_VERSION} LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

option(CFMDC_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(CFMDC_ENABLE_TSAN "Enable ThreadSanitizer" OFF)

include(CheckIPOSupported)
check_ipo_supported(RESULT IPO_SUPPORTED OUTPUT IPO_ERROR)
if(IPO_SUPPORTED AND NOT CFMDC_ENABLE_ASAN AND NOT CFMDC_ENABLE_TSAN)
    if(NOT CMAKE_BUILD_TYPE MATCHES "Debug")
        message(STATUS "LTO/IPO enabled for Release builds")
        set(CMAKE_INTERPROCEDURAL_OPTIMIZATION TRUE)
    endif()
elseif(NOT IPO_SUPPORTED)
    message(WARNING "LTO not supported: ${IPO_ERROR}")
endif()

if(UNIX AND NOT APPLE)
    if(NOT CFMDC_ENABLE_ASAN AND NOT CFMDC_ENABLE_TSAN)
        add_compile_options(
            "$<$<OR:$<CONFIG:Release>,$<CONFIG:MinSizeRel>>:-ffunction-sections>"
            "$<$<OR:$<CONFIG:Release>,$<CONFIG:MinSizeRel>>:-fdata-sections>"
        )
        add_link_options(
            "$<$<OR:$<CONFIG:Release>,$<CONFIG:MinSizeRel>>:-Wl,--strip-all>"
            "$<$<OR:$<CONFIG:Release>,$<CONFIG:MinSizeRel>>:-Wl,--gc-sections>"
        )
    endif()
endif()

if(MSVC)
    set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")
    add_compile_options(/utf-8 /W4 /permissive- /EHsc)
    add_compile_definitions(_CRT_SECURE_NO_WARNINGS)
    if(CFMDC_ENABLE_ASAN)
        add_compile_options(/fsanitize=address)
    endif()
else()
    add_compile_options(-Wall -Wextra -Wpedantic)
    if(CFMDC_ENABLE_ASAN)
        add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
        add_link_options(-fsanitize=address)
    endif()
    if(CFMDC_ENABLE_TSAN)
        add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
        add_link_options(-fsanitize=thread)
    endif()
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        add_compile_options(-fPIC -pthread)
        set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -Wl,--as-needed")
        if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            add_link_options(-fuse-ld=lld)
            message(STATUS "Linux toolchain: clang/clang++ with lld and system libstdc++")
        endif()

        set(CMAKE_SKIP_BUILD_RPATH FALSE)
        set(CMAKE_BUILD_WITH_INSTALL_RPATH TRUE)
        set(CMAKE_INSTALL_RPATH "$ORIGIN")
        set(CMAKE_BUILD_RPATH "$ORIGIN")
    endif()
endif()

add_compile_definitions(
    "$<$<NOT:$<CONFIG:Debug>>:SPDLOG_ACTIVE_LEVEL=SPDLOG_LEVEL_INFO>"
    "$<$<CONFIG:Debug>:SPDLOG_ACTIVE_LEVEL=SPDLOG_LEVEL_TRACE>"
)

option(CFMDC_ENABLE_ARCH_V3 "Enable x86-64-v3 (AVX2) optimization" ON)

if(CFMDC_ENABLE_ARCH_V3)
    if(MSVC)
        if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            add_compile_options(/clang:-march=x86-64-v3)
            message(STATUS "Build Architecture: x86-64-v3 (via /clang:-march=x86-64-v3 for clang-cl)")
        else()
            add_compile_options(/arch:AVX2)
            message(STATUS "Build Architecture: x86-64-v3 (via /arch:AVX2 for MSVC)")
        endif()
    else()
        include(CheckCXXCompilerFlag)
        check_cxx_compiler_flag("-march=x86-64-v3" COMPILER_SUPPORTS_ARCH_V3)

        if(COMPILER_SUPPORTS_ARCH_V3)
            add_compile_options(-march=x86-64-v3)
            message(STATUS "Build Architecture: x86-64-v3 (Supported by compiler)")
        else()
            message(STATUS "Build Architecture: x86-64-v3 (Legacy fallback: -mavx2 -mfma)")
            add_compile_options(-mavx2 -mfma -mbmi -mbmi2)
        endif()
    endif()
else()
    message(STATUS "Build Architecture: Default (Generic x86-64)")
endif()

function(cfmdc_apply_linux_clang_cxx_runtime target_name)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_link_libraries(${target_name} PRIVATE stdc++)
    endif()
endfunction()

function(cfmdc_apply_version_metadata target_name)
    set(visibility PRIVATE)
    if(ARGC GREATER 1)
        set(visibility "${ARGV1}")
    endif()
    target_compile_definitions(${target_name} ${visibility} CFMDC_VERSION="${PROJECT_VERSION}")
endfunction()

# ==============================================================================
# 依赖查找
# ==============================================================================
find_package(spdlog CONFIG REQUIRED)
find_package(tomlplusplus CONFIG REQUIRED)
find_package(args CONFIG REQUIRED)
find_package(Arrow CONFIG REQUIRED)
find_package(Parquet CONFIG REQUIRED)
if(ARROW_MIMALLOC)
    find_package(mimalloc CONFIG REQUIRED)
endif()
find_package(CTP MODULE REQUIRED)

include(CopyCTP)

# ==============================================================================
# 构建目标
# ==============================================================================
add_library(cfmdc_storage STATIC
    src/utils/FileManager.cpp
    src/utils/ParquetWriter.cpp
)

target_include_directories(cfmdc_storage PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

cfmdc_apply_version_metadata(cfmdc_storage PRIVATE)

target_link_libraries(cfmdc_storage PUBLIC
    spdlog::spdlog
    CTP::ctp
    Arrow::arrow_static
    Parquet::parquet_static
)

if(ARROW_MIMALLOC)
    target_link_libraries(cfmdc_storage PUBLIC mimalloc)
endif()

if(MSVC)
    target_compile_definitions(cfmdc_storage PUBLIC ARROW_STATIC PARQUET_STATIC)
endif()

add_library(cfmdc_core STATIC
    src/config/Config.cpp
    src/utils/ApiWrapper.cpp
    src/core/TraderSpi.cpp
    src/core/MdSpi.cpp
    src/core/Application.cpp
)

cfmdc_apply_version_metadata(cfmdc_core PUBLIC)

target_link_libraries(cfmdc_core PUBLIC
    cfmdc_storage
    tomlplusplus::tomlplusplus
    CTP::ctp
)

add_executable(cfmdc src/main.cpp)

target_link_libraries(cfmdc PRIVATE
    cfmdc_core
    taywee::args
)

cfmdc_apply_linux_clang_cxx_runtime(cfmdc)

copy_ctp_runtime_libs(cfmdc)

install(TARGETS cfmdc RUNTIME DESTINATION bin)
install(FILES config.toml.example DESTINATION etc/cfmdc RENAME config.toml PERMISSIONS OWNER_READ OWNER_WRITE)

if(CFMDC_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
