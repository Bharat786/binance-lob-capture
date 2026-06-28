cmake_minimum_required(VERSION 3.20)
project(binance_lob_capture_hft LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

# ── Compiler flags ─────────────────────────────────────────────────────────────
# Release: -O3 -march=native -flto for maximum performance.
# Debug:   ASan + UBSan for correctness validation.
add_compile_options(
  -Wall -Wextra -Wpedantic -Wno-unused-parameter
  "$<$<CONFIG:Release>:-O3>"
  "$<$<CONFIG:Release>:-march=native>"
  "$<$<CONFIG:Release>:-funroll-loops>"
  "$<$<CONFIG:Release>:-fno-rtti>"
  "$<$<CONFIG:Debug>:-O0>"
  "$<$<CONFIG:Debug>:-g>"
  "$<$<CONFIG:Debug>:-fsanitize=address,undefined>"
)
add_link_options(
  "$<$<CONFIG:Release>:-flto>"
  "$<$<CONFIG:Debug>:-fsanitize=address,undefined>"
)

# ── SIMD detection for RapidJSON ──────────────────────────────────────────────
# -march=native already enables SSE4.2 on modern x86; this just adds the macro.
include(CheckCXXCompilerFlag)
check_cxx_compiler_flag("-msse4.2" HAS_SSE42)
check_cxx_compiler_flag("-msse2"   HAS_SSE2)
if(HAS_SSE42)
  message(STATUS "RapidJSON SIMD: SSE4.2")
  add_compile_definitions(RAPIDJSON_SSE42)
  add_compile_options(-msse4.2)
elseif(HAS_SSE2)
  message(STATUS "RapidJSON SIMD: SSE2")
  add_compile_definitions(RAPIDJSON_SSE2)
  add_compile_options(-msse2)
else()
  message(STATUS "RapidJSON SIMD: scalar")
endif()

# ── Dependencies ───────────────────────────────────────────────────────────────
find_package(OpenSSL REQUIRED)
find_package(Boost 1.74 REQUIRED COMPONENTS system)
find_package(Threads REQUIRED)

include(FetchContent)

FetchContent_Declare(
  rapidjson
  GIT_REPOSITORY https://github.com/Tencent/rapidjson.git
  GIT_TAG        v1.1.0
)
FetchContent_GetProperties(rapidjson)
if(NOT rapidjson_POPULATED)
  FetchContent_Populate(rapidjson)
  add_library(rapidjson INTERFACE)
  target_include_directories(rapidjson SYSTEM INTERFACE ${rapidjson_SOURCE_DIR}/include)
endif()

# ── Core library ───────────────────────────────────────────────────────────────
add_library(hft_core STATIC
  src/decimal.cpp
  src/metrics.cpp
  src/binance_client.cpp
  src/replay.cpp
)

target_include_directories(hft_core PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
  ${Boost_INCLUDE_DIRS}
)

target_link_libraries(hft_core PUBLIC
  Boost::system
  OpenSSL::SSL
  OpenSSL::Crypto
  Threads::Threads
  rapidjson
)

# ── Main executable ────────────────────────────────────────────────────────────
add_executable(binance_capture src/main.cpp)
target_link_libraries(binance_capture PRIVATE hft_core)

# ── Tests ──────────────────────────────────────────────────────────────────────
option(BUILD_TESTS "Build unit tests" OFF)
if(BUILD_TESTS)
  FetchContent_Declare(
    Catch2
    GIT_REPOSITORY https://github.com/catchorg/Catch2.git
    GIT_TAG        v3.5.2
  )
  FetchContent_MakeAvailable(Catch2)

  add_executable(unit_tests tests/unit_tests.cpp)
  target_include_directories(unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
  target_link_libraries(unit_tests PRIVATE hft_core Catch2::Catch2WithMain)
  include(CTest)
  include(Catch)
  catch_discover_tests(unit_tests)
endif()

install(TARGETS binance_capture DESTINATION bin)

message(STATUS "")
message(STATUS "=== binance-lob-capture HFT ===")
message(STATUS "  Build    : ${CMAKE_BUILD_TYPE}")
message(STATUS "  Compiler : ${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
  message(STATUS "  Flags    : -O3 -march=native -flto (Release)")
message(STATUS "  SIMD     : SSE42=${HAS_SSE42}")
message(STATUS "")
