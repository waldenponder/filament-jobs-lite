cmake_minimum_required(VERSION 3.15)
project(filament-jobs-lite LANGUAGES CXX)

find_package(Threads REQUIRED)

# Compile the implementation directly in the consumer, even with BUILD_SHARED_LIBS=ON.
add_library(fjl INTERFACE)
add_library(fjl::fjl ALIAS fjl)
target_sources(fjl INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/src/JobSystem.cpp")
target_include_directories(fjl INTERFACE "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_compile_features(fjl INTERFACE cxx_std_14)
target_link_libraries(fjl INTERFACE Threads::Threads)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    if(NOT DEFINED CMAKE_CXX_STANDARD)
        set(CMAKE_CXX_STANDARD 14)
    endif()
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)

    add_executable(fjl_example examples/basic.cpp)
    target_link_libraries(fjl_example PRIVATE fjl)

    include(CTest)
    if(BUILD_TESTING)
        add_executable(fjl_tests tests/JobSystemTests.cpp)
        target_link_libraries(fjl_tests PRIVATE fjl)
        add_test(NAME fjl_tests COMMAND fjl_tests)
        set_tests_properties(fjl_tests PROPERTIES TIMEOUT 60)
    endif()
endif()
