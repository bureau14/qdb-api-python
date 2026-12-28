cmake_minimum_required(VERSION 3.9.4)

# CMP0141 must be set before project() enables the MSVC ABI.
if(POLICY CMP0141 AND CMAKE_HOST_WIN32 AND NOT "$ENV{QDB_COMPILER_LAUNCHER}" STREQUAL "")
  cmake_policy(SET CMP0141 NEW)
  # ccache supports embedded debug information (/Z7), not compiler PDBs (/Zi).
  set(CMAKE_MSVC_DEBUG_INFORMATION_FORMAT "$<$<CONFIG:Debug,RelWithDebInfo>:Embedded>")
endif()

project(quasardb)
set(CMAKE_EXPORT_COMPILE_COMMANDS TRUE)
set(CMAKE_BUILD_WITH_INSTALL_RPATH TRUE)
set(CMAKE_OSX_DEPLOYMENT_TARGET "10.15")
set(CMAKE_VERBOSE_MAKEFILE FALSE)

if(APPLE)
    # Robustly get the SDK path using xcrun.
    execute_process(
        COMMAND xcrun --sdk macosx --show-sdk-path
        OUTPUT_VARIABLE SDK_PATH
        COMMAND_ERROR_IS_FATAL ANY
    )
    string(STRIP "${SDK_PATH}" CMAKE_OSX_SYSROOT)
endif()

include(CheckIPOSupported)

# Linux release packages of the C API ship a self-contained lib/libqdb_api.a next
# to the shared library. Linking it statically means the wheel no longer has to
# carry libqdb_api.so, so it is the default on Linux. The archive is built with
# gcc16 and needs gcc16's libstdc++ at link time (see docker/Dockerfile).
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  set(QDB_LINK_STATIC_LIB_DEFAULT ON)
else()
  set(QDB_LINK_STATIC_LIB_DEFAULT OFF)
endif()
option(QDB_LINK_STATIC_LIB "Link the bundled static libqdb_api.a instead of the shared qdb_api (Linux only)." ${QDB_LINK_STATIC_LIB_DEFAULT})
option(QDB_TESTS_ENABLED "Build quasardb test suite?" OFF)

set(PACKAGE_NAME quasardb)

if("${CMAKE_SYSTEM_PROCESSOR}" MATCHES "arm"
        OR "${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "aarch64"
        OR "${CMAKE_SYSTEM_PROCESSOR}" MATCHES "cortex"
        OR CMAKE_GENERATOR MATCHES "ARM"
        OR CMAKE_GENERATOR_PLATFORM MATCHES "ARM")
    set(QDB_CPU_IS_ARM ON)
elseif("${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "x86"
        OR "${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "x86_64"
        OR "${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "i686"
        OR "${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "AMD64"
        OR "${CMAKE_SYSTEM_PROCESSOR}" STREQUAL "amd64")
    set(QDB_CPU_IS_X86 ON)
else()
    message(FATAL_ERROR "Unknown CMAKE_SYSTEM_PROCESSOR = ${CMAKE_SYSTEM_PROCESSOR}")
endif()

###
#
# Discover QuasarDB api location, set QDB_API_DIR accordingly.
#
###

set(QDB_API_NAME qdb_api)

message(STATUS "[qdb-api-python] Using qdb api name ${QDB_API_NAME}")

if(DEFINED ENV{QDB_API_PATH})
  message(STATUS "[qdb-api-python] Getting qdb API from environment variable QDB_API_PATH: $ENV{QDB_API_PATH}")
  set(QDB_API_DIR $ENV{QDB_API_PATH})
else()
  set(QDB_API_DIR "${CMAKE_SOURCE_DIR}/../qdb")
endif()

if(QDB_LINK_STATIC_LIB)
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "[qdb-api-python] QDB_LINK_STATIC_LIB is only supported on Linux")
  endif()

  set(QDB_API_LIB "${QDB_API_DIR}/lib/lib${QDB_API_NAME}.a")
  if(NOT EXISTS "${QDB_API_LIB}")
    message(FATAL_ERROR "[qdb-api-python] Static library not found: ${QDB_API_LIB}. Only Release c-api packages ship it; set QDB_LINK_STATIC_LIB=OFF to link the shared library instead.")
  endif()
  if(NOT IS_DIRECTORY "${QDB_API_DIR}/include")
    message(FATAL_ERROR "[qdb-api-python] Please unzip qdb c-api into ${QDB_API_DIR}")
  endif()
  include_directories(SYSTEM ${QDB_API_DIR}/include)
else()
  find_library(
    QDB_API_LIB
    NAMES ${QDB_API_NAME}
    PATHS ${QDB_API_DIR}/lib
    NO_DEFAULT_PATH)

  if(QDB_API_LIB)
    if(NOT IS_DIRECTORY "${QDB_API_DIR}/include")
      message(FATAL_ERROR "[qdb-api-python] Please unzip qdb c-api into ${QDB_API_DIR}")
    endif()
    include_directories(SYSTEM ${QDB_API_DIR}/include)
  else()
    find_library(QDB_API_LIB NAMES ${QDB_API_NAME})
  endif()
endif()

message(STATUS "[qdb-api-python] Resolved QDB API library location: ${QDB_API_LIB}")

if(NOT QDB_API_LIB)
  message(
    FATAL_ERROR
      "\n\
                      ************************************************************************** \n\
                      \n\
                      Unable to locate QuasarDB library: please install the QuasarDB API library. \n\
                      \n\
                      For more information, please consult the manual: \n\
                        https://doc.quasardb.net/master/api/c.html. \n\
                      \n\
                      **************************************************************************"
  )
endif()





###
#
# Discover qdb-api-python git commit hash we use as version
#
###
find_package(Git)

if(GIT_FOUND)
  execute_process(
    COMMAND ${GIT_EXECUTABLE} log -1 "--format=format:%H"
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    OUTPUT_VARIABLE QDB_GIT_HASH)
else()
  message(FATAL_ERROR "Git not installed, can't find git commit hash")
endif()



###
#
# High-level compiler/OS-independent cmake options
#
###

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)


###
#
# Probe compiler/OS
#
###

if ("${CMAKE_CXX_COMPILER_ID}" MATCHES "Clang")
  message(STATUS "[qdb-api-python] Detected: clang compiler")
  set(CLANG TRUE)
elseif ("${CMAKE_CXX_COMPILER_ID}" STREQUAL "GNU")
  message(STATUS "[qdb-api-python] Detected: gcc")
  set(GNU TRUE)
elseif ("${CMAKE_CXX_COMPILER_ID}" STREQUAL "MSVC")
  message(STATUS "[qdb-api-python] Detected: msvc")
  set(MSVC TRUE)
  set(WINDOWS TRUE)

  if(CMAKE_SIZEOF_VOID_P EQUAL 8)
    message(STATUS "[qdb-api-python] Detected: win64")
    set(WIN64 TRUE)
  elseif(CMAKE_SIZEOF_VOID_P EQUAL 4)
    message(STATUS "[qdb-api-python] Detected: win32")
    set(WIN32 TRUE)
  endif()
endif()

if (CMAKE_HOST_APPLE)
  message(STATUS "[qdb-api-python] Detected: apple host")
  set(APPLE TRUE)
elseif(CMAKE_SYSTEM_NAME MATCHES "FreeBSD")
  message(STATUS "[qdb-api-python] Detected: freebsd")
  set(FREEEBSD TRUE)
elseif(CMAKE_SYSTEM_NAME MATCHES "Linux")
  message(STATUS "[qdb-api-python] Detected: linux")
  set(LINUX TRUE)
endif()


###
#
# Compile options based on compiler/OS
#
###

# Normalize checkout paths for the ccache-enabled CI wheel builds.
if(DEFINED ENV{QDB_COMPILER_LAUNCHER} AND NOT "$ENV{CCACHE_BASEDIR}" STREQUAL ""
   AND (CLANG OR GNU) AND NOT CMAKE_CXX_COMPILER_FRONTEND_VARIANT STREQUAL "MSVC")
  add_compile_options("$<$<COMPILE_LANGUAGE:CXX>:-ffile-prefix-map=$ENV{CCACHE_BASEDIR}=.>")
  if(CLANG)
    add_compile_options(
      "$<$<COMPILE_LANGUAGE:CXX>:-ffile-compilation-dir=.>"
      "$<$<COMPILE_LANGUAGE:CXX>:-Wdate-time>")
  endif()
endif()

if(CLANG OR GNU)
  if(CLANG AND NOT APPLE)
    # Clang + Ninja eats colors
    add_compile_options(
      -fdiagnostics-color=always
      -ftemplate-backtrace-limit=0
      -fmacro-backtrace-limit=0)
  endif()

  if (LINUX)
    add_compile_options(
      -Wno-register
      -Wall
      -fconcepts-diagnostics-depth=3

      $<$<CONFIG:Debug>:-Og>
      $<$<CONFIG:Release>:-O3>
      )

    # Can we perhaps make different builds, one for core2 and another
    # for haswell?

    if(QDB_CPU_IS_X86)
      add_compile_options(-march=core2)
    endif()
  endif()

  if (CLANG)
    add_compile_options(
      -fcolor-diagnostics # force color output on ninja
      -fmacro-backtrace-limit=0
      $<$<CONFIG:Release>:-O3>
      $<$<OR:$<CONFIG:Debug>,$<CONFIG:RelWithDebInfo>>:-g>
      $<$<CONFIG:Release>:-ftree-vectorize>)
  elseif (GNU)
    add_compile_options(
      -fdata-sections
      -ffunction-sections
      -fno-stack-protector

      -fnon-call-exceptions
      -ftrack-macro-expansion=0
      $<$<CONFIG:Release>:-O3>
      $<$<CONFIG:Debug>:-Og>
      $<$<CONFIG:Debug>:-fno-eliminate-unused-debug-types>
      $<$<OR:$<CONFIG:Debug>,$<CONFIG:RelWithDebInfo>>:-ggdb>)
  endif()


elseif (MSVC)
  message(STATUS "[qdb-api-python] Detected: msvc")
  add_definitions(/DSTATIC_LINKED)
  add_definitions(/D_CRT_SECURE_NO_WARNINGS=1)

  add_compile_options(
    /volatile:iso
    /Gy
    /Zc:wchar_t
    /wd5033
    /MT
    /EHa
    /GR
    /GF

    # Debug: Turns off all optimizations in the program and speeds compilation.
    # Non-debug: Selects full optimization.
    $<IF:$<CONFIG:Debug>,/Od,/Ox>
    $<$<CONFIG:Debug>:/RTC1>       # Enable the run-time error checks feature, in conjunction with the runtime_checks pragma.

    $<$<NOT:$<CONFIG:Debug>>:/Oi>  # Replaces some function calls with intrinsic or otherwise special forms of the function that help your application run faster.
    $<$<NOT:$<CONFIG:Debug>>:/Ot>  # Maximizes the speed of EXEs and DLLs by instructing the compiler to favor speed over size.
    $<$<NOT:$<CONFIG:Debug>>:/Oy>  # Suppresses creation of frame pointers on the call stack.
    $<$<NOT:$<CONFIG:Debug>>:/GS-> # Suppresses Buffer Security Check


  )
endif()

###
#
# Link options based on compiler/OS
#
###


if (CLANG)
  if(QDB_LINKER)
    if(QDB_LINKER STREQUAL "lld")
      if(APPLE)
        message(STATUS "[qdb-api-python] Detected: clang + lld + apple")
        add_link_options(--ld-path=ld64.lld)
      elseif(WIN32)
        message(STATUS "[qdb-api-python] Detected: clang + lld + win32")
        add_link_options(--ld-path=lld-link)
      else()
        message(STATUS "[qdb-api-python] Detected: clang + lld (other)")
        add_link_options(--ld-path=ld.lld)
      endif()
    else()
      message(STATUS "[qdb-api-python] Detected: clang + qdb_linker (other)")
      add_link_options(--ld-path=${QDB_LINKER})
    endif()
  endif()

  # clang + anything not apple
  if(NOT APPLE)
    message(STATUS "[qdb-api-python] Detected: clang + not apple")
    add_link_options(
      -Qunused-arguments
      -Wl,--gc-sections)
  endif()
endif()

###
#
# Third-party libraries
#
###

message(STATUS "[qdb-api-python] Including thirdparty libraries with binary directory ${CMAKE_LIBRARY_OUTPUT_DIRECTORY}")
include_directories(SYSTEM ../thirdparty/date/include)
include_directories(SYSTEM ../thirdparty/range-v3/include)

add_subdirectory(../thirdparty/ ${CMAKE_LIBRARY_OUTPUT_DIRECTORY})

include_directories(SYSTEM qdb/include)
include_directories(${CMAKE_SOURCE_DIR})
include_directories(../quasardb/)


#
# step 2: copy the libraries
#
# Based on the OS, we copy the relevant files into our output directory. This
# matches the `extdir` as defined in setup.py's CMakeBuild.build_extension().
# A statically linked extension has nothing to ship, so this is skipped.

if(NOT QDB_LINK_STATIC_LIB)
  # We need to detect the _actual_ location of the qdb api lib file, lest we
  # accidentally copy the symlink instead of the file.
  get_filename_component(QDB_API_LIB_REAL ${QDB_API_LIB} REALPATH)
  get_filename_component(QDB_API_LIB_REAL_NAME ${QDB_API_LIB_REAL} NAME)

  set(FILES_TO_COPY)

  if(WIN32)
    list(APPEND FILES_TO_COPY "${QDB_API_DIR}/bin/${QDB_API_NAME}.dll")
  elseif(APPLE)
    file(
      GLOB SO_LIBS
      LIST_DIRECTORIES false
      "${QDB_API_DIR}/lib/libc[x+][x+]*.dylib")

    list(APPEND FILES_TO_COPY "${QDB_API_LIB_REAL}" ${SO_LIBS})
  elseif("${CMAKE_SYSTEM_NAME}" STREQUAL "FreeBSD")
    file(
      GLOB SO_LIBS
      LIST_DIRECTORIES false
      "${QDB_API_DIR}/lib/libc[x+][x+]*.so*")

    list(APPEND FILES_TO_COPY "${QDB_API_LIB_REAL}" ${SO_LIBS})
  else()
    list(APPEND FILES_TO_COPY "${QDB_API_LIB_REAL}")
    # Is there a case where the C API library is not called libqdb_api.so?
    # file(RENAME "${CMAKE_LIBRARY_OUTPUT_DIRECTORY}/${QDB_API_LIB_REAL_NAME}"
    # "${CMAKE_LIBRARY_OUTPUT_DIRECTORY}/libqdb_api.so")
  endif()

  message(STATUS "[qdb-api-python] Files to copy: ${FILES_TO_COPY}")
  file(COPY ${FILES_TO_COPY} DESTINATION "${CMAKE_LIBRARY_OUTPUT_DIRECTORY}")

  # for Apple we need to change the id otherwise we won't be able to load the
  # extension
  if(APPLE)
    execute_process(COMMAND install_name_tool -id "@loader_path/lib${QDB_API_NAME}.dylib"
                            ${CMAKE_LIBRARY_OUTPUT_DIRECTORY}/lib${QDB_API_NAME}.dylib)
  endif()
endif()

set(QDB_FILES
  blob.hpp
  cluster.cpp
  cluster.hpp
  concepts.hpp
  continuous.cpp
  continuous.hpp
  convert.hpp
  direct_blob.hpp
  direct_handle.hpp
  direct_integer.hpp
  dispatch.hpp
  double.hpp
  entry.hpp
  error.hpp
  handle.cpp
  handle.hpp
  integer.hpp
  logger.cpp
  logger.hpp
  masked_array.hpp
  metrics.cpp
  metrics.hpp
  module.cpp
  module.hpp
  node.hpp
  numpy.cpp
  numpy.hpp
  object_tracker.hpp
  options.hpp
  perf.hpp
  properties.cpp
  properties.hpp
  pytypes.hpp
  query.cpp
  query.hpp
  reader.cpp
  reader.hpp
  reader_fwd.hpp
  query_reader.cpp
  query_reader.hpp
  remove_cvref.hpp
  string.hpp
  table.cpp
  table.hpp
  table_fwd.hpp
  tag.hpp
  timestamp.hpp
  traits.hpp
  ts_iterator.hpp
  utils.cpp
  utils.hpp
  version.hpp
  writer.hpp
  writer_fwd.hpp
  convert/array.hpp
  convert/point.hpp
  convert/range.hpp
  convert/unicode.hpp
  convert/util.hpp
  convert/value.hpp
  detail/invoke.hpp
  detail/qdb_resource.hpp
  detail/retry.cpp
  detail/retry.hpp
  detail/sleep.hpp
  detail/ts_column.hpp
  detail/writer.cpp
  detail/writer.hpp
  utils/blob_deque.hpp
  utils/ostream.hpp
  utils/permutation.hpp
  utils/stable_sort.hpp
  utils/unzip_view.hpp
)

set(QDB_TEST_FILES "")

if(QDB_TESTS_ENABLED)
  message(WARNING "\
------------------------------------------------------------------ \
[qdb-api-python] Tests enabled -- do not enable for release builds \
------------------------------------------------------------------ \ ")

  add_compile_definitions(QDB_TESTS_ENABLED)

  set(QDB_TEST_FILES
    ../tests/conftest.cpp
    ../tests/conftest.hpp
    ../tests/test_convert.cpp

    ../tests/detail/mock_failure.hpp
    ../tests/detail/mock_failure.cpp
    ../tests/detail/sleep.hpp
  )
endif()

# step 3: build
pybind11_add_module(
  quasardb

  ${QDB_FILES}
  ${QDB_TEST_FILES})

target_compile_definitions(quasardb PUBLIC QDB_PY_VERSION="${QDB_PY_VERSION}")
# Only properties.cpp includes version.hpp. Keep other cache keys stable across commits.
set_property(SOURCE properties.cpp APPEND PROPERTY COMPILE_DEFINITIONS QDB_GIT_HASH="${QDB_GIT_HASH}")
if(QDB_LINK_STATIC_LIB)
  # libqdb_api.a bundles every QuasarDB dependency (rocksdb, tbb, arrow, ...);
  # only the C runtime and the C++ runtime are left for the final link. The
  # C++ runtime comes from the compiler through -static-libstdc++ below.
  target_compile_definitions(quasardb PUBLIC QDB_API_STATIC_LINK=1)
  target_link_libraries(quasardb PUBLIC ${QDB_API_LIB} m dl pthread rt)

  # Keep every symbol pulled from the archive local to the extension, so that
  # e.g. the bundled tbb or arrow can never be resolved by another module
  # loaded in the same interpreter.
  target_link_options(quasardb PUBLIC "LINKER:--exclude-libs,ALL")

  # TEMPORARY(QDB-20060): remove once quasardb-build runs on RHEL8 (glibc 2.28).
  # The archive is built on glibc 2.26 and linked here on glibc 2.28; pin the
  # libm symbols whose default version moved in between to the old version so
  # the wheel keeps its manylinux_2_26 tag. See detail/glibc_compat.cpp.
  target_sources(quasardb PRIVATE detail/glibc_compat.cpp)
  set_source_files_properties(detail/glibc_compat.cpp PROPERTIES COMPILE_OPTIONS "-fno-lto;-fno-builtin")
else()
  target_link_libraries(quasardb PUBLIC ${QDB_API_LIB})
endif()

if(CMAKE_COMPILER_IS_GNUCXX)
  target_link_options(
    quasardb
    PUBLIC
    -static-libgcc
    -static-libstdc++
  )
endif()

if(APPLE)
  # Recent libc++ SDKs removed the private visibility macros used by meta's
  # standard container forward declarations.
  target_compile_definitions(quasardb
                             PRIVATE META_NO_STD_FORWARD_DECLARATIONS)
endif()

if(APPLE)
  set_target_properties(quasardb PROPERTIES INSTALL_RPATH "@loader_path")
else()
  set_target_properties(quasardb PROPERTIES INSTALL_RPATH "$ORIGIN/")
endif()

if (CLANG OR GNU)
  if (NOT APPLE)
    check_ipo_supported(RESULT LTO_SUPPORTED OUTPUT error)
    if (LTO_SUPPORTED)
      message(STATUS "[qdb-api-python] Enabling LTO")
      set_target_properties(quasardb PROPERTIES INTERPROCEDURAL_OPTIMIZATION TRUE)
    else()
      message(STATUS "[qdb-api-python] Disabling LTO")
      set_target_properties(quasardb PROPERTIES INTERPROCEDURAL_OPTIMIZATION FALSE)
    endif()
  endif()
endif()
