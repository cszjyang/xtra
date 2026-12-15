cmake_minimum_required(VERSION 3.2)

# Set compilers (must be before project())
set(CMAKE_C_COMPILER /usr/bin/clang-15)
set(CMAKE_CXX_COMPILER /usr/bin/clang++-15)

# Use the project-local vcpkg installed by scripts/setup.sh (must be before project()).
set(XTRA_VCPKG_ROOT "${CMAKE_CURRENT_LIST_DIR}/.deps/vcpkg"
    CACHE PATH "XTRA-local vcpkg root")
set(CMAKE_TOOLCHAIN_FILE "${XTRA_VCPKG_ROOT}/scripts/buildsystems/vcpkg.cmake"
    CACHE FILEPATH "Vcpkg toolchain file" FORCE)

if(NOT EXISTS "${CMAKE_TOOLCHAIN_FILE}")
    message(FATAL_ERROR
        "Project-local vcpkg is missing. Run ./scripts/setup.sh HOST first.")
endif()

# Set vcpkg target triplet to use native version
set(VCPKG_TARGET_TRIPLET "x64-linux-native" CACHE STRING "Vcpkg target triplet")
set(VCPKG_OVERLAY_TRIPLETS "${CMAKE_CURRENT_LIST_DIR}/cmake/triplets"
    CACHE PATH "XTRA vcpkg overlay triplets")

project(xtra)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Debug/Release mode toggle
set(DEBUG_MODE OFF)

# Cache mode: NONE (no cache) | ADDRESS (address only) | FULL (address + data, default)
if(NOT DEFINED CACHE_MODE)
    set(CACHE_MODE "FULL")
endif()
if(CACHE_MODE STREQUAL "ADDRESS")
    set(CACHE_MODE_FLAG "-DENABLE_ADDRESS_CACHE")
elseif(CACHE_MODE STREQUAL "FULL")
    set(CACHE_MODE_FLAG "-DENABLE_ADDRESS_CACHE -DENABLE_DATA_CACHE")
elseif(NOT CACHE_MODE STREQUAL "NONE")
    message(FATAL_ERROR "Invalid CACHE_MODE: ${CACHE_MODE}. Use: NONE, ADDRESS, or FULL")
endif()
message(STATUS "Cache mode: ${CACHE_MODE}")

# LamportFast latch for non-cache-coherent CXL memory
# Usage: cmake -DENABLE_LAMPORT_FAST=ON ..  (non-cache-coherent CXL mode)
#        cmake -DENABLE_LAMPORT_FAST=OFF .. (hardware cache coherence mode)
if(NOT DEFINED ENABLE_LAMPORT_FAST)
    set(ENABLE_LAMPORT_FAST OFF)
endif()
if(ENABLE_LAMPORT_FAST)
    set(LAMPORT_FAST_FLAG "-DENABLE_LAMPORT_FAST=1")
    message(STATUS "LamportFast latch: ENABLED (non-cache-coherent CXL mode)")
else()
    set(LAMPORT_FAST_FLAG "-DENABLE_LAMPORT_FAST=0")
    message(STATUS "LamportFast latch: DISABLED (hardware cache coherence mode)")
endif()

# YCSB value size configuration (optional)
set(YCSB_VALUE_SIZE 128)
# If not set: uses default 10 fields × 100 bytes = ~1000 bytes (backward compatible)
# If set: uses 1 field of specified size
# Usage: cmake -DYCSB_VALUE_SIZE=256 ..
if(DEFINED YCSB_VALUE_SIZE)
    message(STATUS "YCSB custom value size: ${YCSB_VALUE_SIZE} bytes (single field mode)")
    set(YCSB_VALUE_SIZE_FLAG "-DYCSB_VALUE_SIZE=${YCSB_VALUE_SIZE}")
else()
    message(STATUS "YCSB default value size: ~1000 bytes (10 fields x 100 bytes, legacy mode)")
    set(YCSB_VALUE_SIZE_FLAG "")
endif()

set(CMAKE_C_STANDARD 17)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED True)

# Conditional compilation flags based on DEBUG_MODE
if(DEBUG_MODE)
    message(STATUS "Building in DEBUG mode")
    set(CMAKE_CXX_FLAGS "-pthread -Wall -fno-omit-frame-pointer -pedantic -O0 -march=native -g3 \
                        -Wno-long-long -Wno-unused-variable -Wno-unused-but-set-variable \
                        -Wno-variadic-macros -Wno-unused-lambda-capture -Wno-c99-extensions \
                        -Wno-zero-length-array -Wno-deprecated-declarations ${YCSB_VALUE_SIZE_FLAG} ${CACHE_MODE_FLAG} ${LAMPORT_FAST_FLAG}"
    )
    set(CMAKE_EXE_LINKER_FLAGS "-O0 -no-pie -fuse-ld=lld-15")
else()
    message(STATUS "Building in RELEASE mode")
    set(CMAKE_CXX_FLAGS "-pthread -Wall -fno-omit-frame-pointer -pedantic -O3 -march=native -DNDEBUG -g3 \
                        -Wno-long-long -Wno-unused-variable -Wno-unused-but-set-variable \
                        -Wno-variadic-macros -Wno-unused-lambda-capture -Wno-c99-extensions \
                        -Wno-zero-length-array -Wno-deprecated-declarations ${YCSB_VALUE_SIZE_FLAG} ${CACHE_MODE_FLAG} ${LAMPORT_FAST_FLAG}"
    )
    set(CMAKE_EXE_LINKER_FLAGS "-O3 -march=native -no-pie -fuse-ld=lld-15")
endif()

# include path
include_directories(
        ${CMAKE_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc
)

find_library(jemalloc_lib jemalloc)

# Find folly library from vcpkg
find_package(folly CONFIG REQUIRED)

# all misc CPP files
file(GLOB_RECURSE MISC_CPP_FILES common/*.cpp protocol/Pasha/*.cpp protocol/SundialPasha/*.cpp protocol/TwoPLPasha/*.cpp protocol/XTRA/*.cpp core/*.cpp)
add_library(misc_cpp STATIC ${MISC_CPP_FILES})
target_link_libraries(misc_cpp Folly::folly)

# TPCC benchmark
add_executable(bench_tpcc bench_tpcc.cpp)
target_link_libraries(bench_tpcc misc_cpp ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a ${jemalloc_lib} Folly::folly)

# YCSB benchmark
add_executable(bench_ycsb bench_ycsb.cpp)
target_link_libraries(bench_ycsb misc_cpp ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a ${jemalloc_lib} Folly::folly)

# SmallBank benchmark
add_executable(bench_smallbank bench_smallbank.cpp)
target_link_libraries(bench_smallbank misc_cpp ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a ${jemalloc_lib} Folly::folly)

set(XTRA_BENCHMARK_TARGETS
    bench_ycsb
    bench_tpcc
    bench_smallbank
)

if(ENABLE_LAMPORT_FAST)
    foreach(BENCHMARK_TARGET IN LISTS XTRA_BENCHMARK_TARGETS)
        set_target_properties(${BENCHMARK_TARGET} PROPERTIES
            OUTPUT_NAME "${BENCHMARK_TARGET}_nhcc")
    endforeach()
endif()

if(NOT ENABLE_LAMPORT_FAST)
    set(XTRA_RECOVERY_LIBS misc_cpp ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a
                           ${jemalloc_lib} Folly::folly)
    add_executable(cxl_fence tools/cxl_fence.cpp)
    target_link_libraries(cxl_fence ${XTRA_RECOVERY_LIBS})

    foreach(workload ycsb smallbank)
        set(target bench_${workload}_recovery_test)
        add_executable(${target} EXCLUDE_FROM_ALL bench_${workload}.cpp)
        target_compile_definitions(${target} PRIVATE XTRA_RECOVERY_FAULT_INJECT=1)
        target_link_libraries(${target} ${XTRA_RECOVERY_LIBS})
    endforeach()
endif()

add_executable(wal_frame_test EXCLUDE_FROM_ALL tests/wal_frame_test.cpp)
target_link_libraries(wal_frame_test misc_cpp Folly::folly)

# Clang-format target
find_program(CLANG_FORMAT_EXE
  NAMES clang-format-15 clang-format-14 clang-format
)

if(CLANG_FORMAT_EXE)
  set(TARGET_DIRS benchmark common core protocol)
  set(ALL_SOURCE_FILES "")
  
  foreach(DIR ${TARGET_DIRS})
    file(GLOB_RECURSE DIR_FILES
      ${CMAKE_SOURCE_DIR}/${DIR}/*.c
      ${CMAKE_SOURCE_DIR}/${DIR}/*.cc
      ${CMAKE_SOURCE_DIR}/${DIR}/*.cpp
      ${CMAKE_SOURCE_DIR}/${DIR}/*.h
      ${CMAKE_SOURCE_DIR}/${DIR}/*.hpp
    )
    list(APPEND ALL_SOURCE_FILES ${DIR_FILES})
  endforeach()

  # Add root files non-recursively
  file(GLOB ROOT_FILES
    ${CMAKE_SOURCE_DIR}/*.c
    ${CMAKE_SOURCE_DIR}/*.cc
    ${CMAKE_SOURCE_DIR}/*.cpp
    ${CMAKE_SOURCE_DIR}/*.h
    ${CMAKE_SOURCE_DIR}/*.hpp
  )
  list(APPEND ALL_SOURCE_FILES ${ROOT_FILES})

  add_custom_target(format
    COMMAND ${CLANG_FORMAT_EXE} -style=file:${CMAKE_SOURCE_DIR}/.clang-format -i ${ALL_SOURCE_FILES}
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    COMMENT "Running clang-format on source files"
  )
endif()
