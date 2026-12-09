cmake_minimum_required(VERSION 3.14)
project(flatlog VERSION 0.0.2 LANGUAGES C CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

string(COMPARE EQUAL "${CMAKE_SOURCE_DIR}" "${CMAKE_CURRENT_SOURCE_DIR}" FLATLOG_IS_TOP_LEVEL)

option(FLATLOG_BUILD_TESTS "Build flatlog unit tests" ${FLATLOG_IS_TOP_LEVEL})
option(FLATLOG_BUILD_TOOLS "Build flatlogd daemon and flatlog_cat CLI" ${FLATLOG_IS_TOP_LEVEL})
option(FLATLOG_BUILD_EXAMPLES "Build flatlog examples" ${FLATLOG_IS_TOP_LEVEL})
option(FLATLOG_BUILD_BENCHMARKS "Build flatlog benchmarks" ${FLATLOG_IS_TOP_LEVEL})
option(FLATLOG_INSTALL "Generate CMake install target" ${FLATLOG_IS_TOP_LEVEL})

if(FLATLOG_IS_TOP_LEVEL)
    set(CMAKE_CXX_STANDARD 20)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
endif()

find_package(Threads REQUIRED)

add_library(flatlog INTERFACE)
add_library(flatlog::flatlog ALIAS flatlog)

target_include_directories(flatlog INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_compile_features(flatlog INTERFACE cxx_std_20)
target_link_libraries(flatlog INTERFACE Threads::Threads)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    target_link_libraries(flatlog INTERFACE rt)
endif()

if(FLATLOG_BUILD_TESTS)
    enable_testing()

    add_executable(test_ring_buffer tests/test_ring_buffer.cpp)
    target_link_libraries(test_ring_buffer PRIVATE flatlog::flatlog)
    add_test(NAME ring_buffer COMMAND test_ring_buffer)

    add_executable(test_shm_crash tests/test_shm_crash.cpp)
    target_link_libraries(test_shm_crash PRIVATE flatlog::flatlog)
    add_test(NAME shm_crash COMMAND test_shm_crash)

    add_executable(test_decoder tests/test_decoder.cpp)
    target_link_libraries(test_decoder PRIVATE flatlog::flatlog)
    add_test(NAME decoder COMMAND test_decoder)
endif()

if(FLATLOG_BUILD_TOOLS)
    add_executable(flatlogd daemon/flatlogd.cpp)
    target_link_libraries(flatlogd PRIVATE flatlog::flatlog)

    add_executable(flatlog_cat tools/flatlog_cat.cpp)
    target_link_libraries(flatlog_cat PRIVATE flatlog::flatlog)
endif()

if(FLATLOG_BUILD_EXAMPLES)
    add_executable(demo_producer examples/demo_producer.cpp)
    target_link_libraries(demo_producer PRIVATE flatlog::flatlog)
endif()

if(FLATLOG_BUILD_BENCHMARKS)
    add_executable(bench_flatlog benchmarks/bench_flatlog.cpp)
    target_link_libraries(bench_flatlog PRIVATE flatlog::flatlog)
endif()

if(FLATLOG_INSTALL)
    install(TARGETS flatlog
        EXPORT flatlogTargets
    )
    install(DIRECTORY include/
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    )

    if(FLATLOG_BUILD_TOOLS)
        install(TARGETS flatlogd flatlog_cat
            RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        )
    endif()

    set(FLATLOG_CMAKE_INSTALL_DIR "${CMAKE_INSTALL_LIBDIR}/cmake/flatlog")

    install(EXPORT flatlogTargets
        FILE flatlogTargets.cmake
        NAMESPACE flatlog::
        DESTINATION "${FLATLOG_CMAKE_INSTALL_DIR}"
    )

    configure_package_config_file(
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/flatlogConfig.cmake.in"
        "${CMAKE_CURRENT_BINARY_DIR}/flatlogConfig.cmake"
        INSTALL_DESTINATION "${FLATLOG_CMAKE_INSTALL_DIR}"
    )

    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/flatlogConfigVersion.cmake"
        VERSION ${PROJECT_VERSION}
        COMPATIBILITY SameMajorVersion
        ARCH_INDEPENDENT
    )

    install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/flatlogConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/flatlogConfigVersion.cmake"
        DESTINATION "${FLATLOG_CMAKE_INSTALL_DIR}"
    )
endif()

# 1. ASan + UBSan: check memory bounds and alignment
# cmake -B build-asan -DCMAKE_CXX_FLAGS="-O2 -g -fsanitize=address,undefined -fno-omit-frame-pointer"
# cmake --build build-asan && ctest --test-dir build-asan --output-on-failure

# 2. TSan: verify lock-free concurrency memory ordering
# cmake -B build-tsan -DCMAKE_CXX_FLAGS="-O2 -g -fsanitize=thread -fno-omit-frame-pointer"
# cmake --build build-tsan && ctest --test-dir build-tsan --output-on-failure
