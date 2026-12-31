cmake_minimum_required(VERSION 3.24)
project(libmosquitto_cpp LANGUAGES C CXX)

include(FetchContent)
include(GNUInstallDirs)
FetchContent_Declare(mosquitto
    GIT_REPOSITORY https://github.com/eclipse-mosquitto/mosquitto.git
    GIT_TAG        v2.1.4 # .github/upstream-check.sh reads and bumps this line
    GIT_SHALLOW    TRUE
    SOURCE_SUBDIR  none # not its CMake project: that one stops without cJSON, and on Windows without pthreads4w
)

# C++17 stand-ins for std::expected and std::span (header-only; the header picks std:: when it can).
# SOURCE_SUBDIR points nowhere on purpose: we only need their headers, not their CMake projects.
FetchContent_Declare(tl_expected
    GIT_REPOSITORY https://github.com/TartanLlama/expected.git
    GIT_TAG        v1.3.1
    GIT_SHALLOW    TRUE
    SOURCE_SUBDIR  none)
FetchContent_Declare(span_lite
    GIT_REPOSITORY https://github.com/martinmoene/span-lite.git
    GIT_TAG        v0.11.0
    GIT_SHALLOW    TRUE
    SOURCE_SUBDIR  none)
FetchContent_MakeAvailable(mosquitto tl_expected span_lite)

# The client library only, static: no TLS, SOCKS, websockets, broker or plugins (their code in these files is
# switched off by the WITH_* macros left out here). compat/ stands in for cJSON and, on Windows, for pthreads.
file(GLOB mosquitto_lib CONFIGURE_DEPENDS ${mosquitto_SOURCE_DIR}/lib/*.c)
set(common ${mosquitto_SOURCE_DIR}/libcommon)
add_library(mosquitto_client STATIC ${mosquitto_lib} src/libmosquitto_cpp.c
    ${common}/memory_common.c ${common}/mqtt_common.c ${common}/property_common.c ${common}/random_common.c
    ${common}/strings_common.c ${common}/time_common.c ${common}/topic_common.c ${common}/utf8_common.c)
target_include_directories(mosquitto_client
    PUBLIC
        # compat/ first: its mosquitto/libcommon.h replaces upstream's
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/compat>
        $<BUILD_INTERFACE:${mosquitto_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}/libmosquitto_cpp>
    PRIVATE
        $<$<BOOL:${WIN32}>:${CMAKE_CURRENT_SOURCE_DIR}/compat/windows>
        ${mosquitto_SOURCE_DIR} ${mosquitto_SOURCE_DIR}/lib ${mosquitto_SOURCE_DIR}/common ${common}
        ${mosquitto_SOURCE_DIR}/deps)
target_compile_definitions(mosquitto_client PUBLIC LIBMOSQUITTO_STATIC PRIVATE WITH_THREADING)
if(WIN32)
    target_compile_definitions(mosquitto_client PRIVATE WIN32 _CRT_SECURE_NO_WARNINGS _CRT_NONSTDC_NO_DEPRECATE)
    target_link_libraries(mosquitto_client PUBLIC ws2_32)
else()
    target_compile_definitions(mosquitto_client PRIVATE HAVE_GETRANDOM)
    # Keeps the reason of a failed connect in errno: see src/libmosquitto_cpp.c.
    set_source_files_properties(${mosquitto_SOURCE_DIR}/lib/connect.c
        PROPERTIES COMPILE_DEFINITIONS getpeername=libmosquitto_cpp_getpeername)
    set(THREADS_PREFER_PTHREAD_FLAG ON)
    find_package(Threads REQUIRED)
    target_link_libraries(mosquitto_client PUBLIC Threads::Threads)
endif()

add_library(libmosquitto_cpp INTERFACE)
add_library(libmosquitto_cpp::libmosquitto_cpp ALIAS libmosquitto_cpp) # same name as after find_package
target_include_directories(libmosquitto_cpp INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${tl_expected_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${span_lite_SOURCE_DIR}/include>
    # libmosquitto_cpp/ first: our C headers and stand-ins win over other copies in the same prefix
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}/libmosquitto_cpp>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(libmosquitto_cpp INTERFACE mosquitto_client)
target_compile_features(libmosquitto_cpp INTERFACE cxx_std_17)

# cmake --install, then find_package(libmosquitto_cpp CONFIG) + libmosquitto_cpp::libmosquitto_cpp.
install(FILES include/mosquitto.hpp DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
# The C headers, the library and the stand-ins in subdirectories, so they never overwrite another package's copy
# of the same files (a system libmosquitto installs mosquitto/*.h and libmosquitto too).
file(GLOB c_headers CONFIGURE_DEPENDS ${mosquitto_SOURCE_DIR}/include/mosquitto/lib*.h)
list(FILTER c_headers EXCLUDE REGEX "/(libcommon|libcommon_cjson|libmosquittopp)\\.h$")
install(FILES ${c_headers} compat/mosquitto/libcommon.h
    ${mosquitto_SOURCE_DIR}/include/mosquitto/defs.h ${mosquitto_SOURCE_DIR}/include/mosquitto/mqtt_protocol.h
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/libmosquitto_cpp/mosquitto)
install(FILES ${tl_expected_SOURCE_DIR}/include/tl/expected.hpp
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/libmosquitto_cpp/tl)
install(FILES ${span_lite_SOURCE_DIR}/include/nonstd/span.hpp
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/libmosquitto_cpp/nonstd)
install(TARGETS libmosquitto_cpp mosquitto_client EXPORT libmosquitto_cpp-targets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}/libmosquitto_cpp)
install(EXPORT libmosquitto_cpp-targets NAMESPACE libmosquitto_cpp::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/libmosquitto_cpp)
install(FILES cmake/libmosquitto_cpp-config.cmake DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/libmosquitto_cpp)

enable_testing()
add_executable(mosquitto_test test/mosquitto_test.cpp)
target_link_libraries(mosquitto_test PRIVATE libmosquitto_cpp)
add_test(NAME mosquitto_test COMMAND mosquitto_test)
