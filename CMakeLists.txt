# This file is part of GUFI, which is part of MarFS, which is released
# under the BSD license.
#
#
# Copyright (c) 2017, Los Alamos National Security (LANS), LLC
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without modification,
# are permitted provided that the following conditions are met:
#
# 1. Redistributions of source code must retain the above copyright notice, this
# list of conditions and the following disclaimer.
#
# 2. Redistributions in binary form must reproduce the above copyright notice,
# this list of conditions and the following disclaimer in the documentation and/or
# other materials provided with the distribution.
#
# 3. Neither the name of the copyright holder nor the names of its contributors
# may be used to endorse or promote products derived from this software without
# specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
# ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
# IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
# INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
# BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
# DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF
# LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE
# OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF
# ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
#
#
# From Los Alamos National Security, LLC:
# LA-CC-15-039
#
# Copyright (c) 2017, Los Alamos National Security, LLC All rights reserved.
# Copyright 2017. Los Alamos National Security, LLC. This software was produced
# under U.S. Government contract DE-AC52-06NA25396 for Los Alamos National
# Laboratory (LANL), which is operated by Los Alamos National Security, LLC for
# the U.S. Department of Energy. The U.S. Government has rights to use,
# reproduce, and distribute this software.  NEITHER THE GOVERNMENT NOR LOS
# ALAMOS NATIONAL SECURITY, LLC MAKES ANY WARRANTY, EXPRESS OR IMPLIED, OR
# ASSUMES ANY LIABILITY FOR THE USE OF THIS SOFTWARE.  If software is
# modified to produce derivative works, such modified software should be
# clearly marked, so as not to confuse it with the version available from
# LANL.
#
# THIS SOFTWARE IS PROVIDED BY LOS ALAMOS NATIONAL SECURITY, LLC AND CONTRIBUTORS
# "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO,
# THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
# ARE DISCLAIMED. IN NO EVENT SHALL LOS ALAMOS NATIONAL SECURITY, LLC OR
# CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL,
# EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT
# OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
# INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
# CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING
# IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
# OF SUCH DAMAGE.



cmake_minimum_required(VERSION 3.20.0)

# Don't allow in-source build
get_filename_component(CMAKE_SOURCE_DIR "${CMAKE_SOURCE_DIR}" REALPATH)
get_filename_component(CMAKE_BINARY_DIR "${CMAKE_BINARY_DIR}" REALPATH)
if (CMAKE_SOURCE_DIR STREQUAL CMAKE_BINARY_DIR)
  message(FATAL_ERROR "Refusing to build in source directory \"${CMAKE_SOURCE_DIR}\"")
endif()

# Don't allow in-source or in-build installs
# CMAKE_INSTALL_PREFIX is not set by CMake until later on, so set it here so that the real path can be used
set(CMAKE_INSTALL_PREFIX "/usr/local" CACHE PATH "Install path prefix, prepended onto install directories.")
get_filename_component(CMAKE_INSTALL_PREFIX "${CMAKE_INSTALL_PREFIX}" REALPATH)
if (CMAKE_SOURCE_DIR STREQUAL CMAKE_INSTALL_PREFIX)
  message(FATAL_ERROR "Refusing to install into source directory \"${CMAKE_SOURCE_DIR}\"")
endif()
if (CMAKE_BINARY_DIR STREQUAL CMAKE_INSTALL_PREFIX)
  message(FATAL_ERROR "Refusing to install into build directory \"${CMAKE_BINARY_DIR}\"")
endif()

project(GUFI VERSION 0.8.1 LANGUAGES C)

if (APPLE)
  if (NOT CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    message(FATAL_ERROR "Can only build on macOS")
  endif()

  set(DARWIN 1)
endif()

# print version info
find_package(Git)                     # not required
set(VERSION_STRING "${GUFI_VERSION}") # default to CMake project version
if ((GIT_FOUND) AND (EXISTS "${CMAKE_SOURCE_DIR}/.git"))
  # get latest tag
  execute_process(COMMAND "${GIT_EXECUTABLE}" describe --tags --abbrev=0
    WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}"
    OUTPUT_VARIABLE GIT_TAG
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE RESULT
    COMMAND_ERROR_IS_FATAL ANY)

  # get commit of latest tag
  execute_process(COMMAND "${GIT_EXECUTABLE}" rev-list -n 1 "${GIT_TAG}"
    WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}"
    OUTPUT_VARIABLE GIT_TAG_COMMIT
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE RESULT
    COMMAND_ERROR_IS_FATAL ANY)

  # git HEAD commit hash
  execute_process(COMMAND "${GIT_EXECUTABLE}" rev-parse HEAD
    WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}"
    OUTPUT_VARIABLE GIT_HEAD_COMMIT
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE RESULT
    COMMAND_ERROR_IS_FATAL ANY)

  # check if anything has changed
  execute_process(COMMAND "${GIT_EXECUTABLE}" status --porcelain --untracked-files=no
    WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}"
    OUTPUT_VARIABLE GIT_HEAD_MODIFIED
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE RESULT
    COMMAND_ERROR_IS_FATAL ANY)
  string(LENGTH "${GIT_HEAD_MODIFIED}" GIT_HEAD_MODIFIED_LEN)
  set(GIT_HEAD_DIRTY "")
  if (NOT GIT_HEAD_MODIFIED_LEN EQUAL "0")
    set(GIT_HEAD_DIRTY "-dirty")
  endif()

  # if on a tag, show the tag name; otherwise show the commit
  if (GIT_TAG_COMMIT STREQUAL GIT_HEAD_COMMIT)
    set(VERSION_STRING "${GIT_TAG}")
  else()
    execute_process(COMMAND "${GIT_EXECUTABLE}" rev-parse --short "${GIT_HEAD_COMMIT}"
      WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}"
      OUTPUT_VARIABLE GIT_HEAD_COMMIT_SHORT
      OUTPUT_STRIP_TRAILING_WHITESPACE
      COMMAND_ERROR_IS_FATAL ANY)

    set(VERSION_STRING "${GIT_HEAD_COMMIT_SHORT}")
  endif()

  # add "-dirty" if changes are present
  set(VERSION_STRING "${VERSION_STRING}${GIT_HEAD_DIRTY}")
endif()
message(STATUS "GUFI ${VERSION_STRING}")

# Require C11
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

# Need _XOPEN_SRC
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -D_XOPEN_SRC")

# Define the DEBUG macro when building in debug mode
set(CMAKE_C_FLAGS_DEBUG "${CMAKE_C_FLAGS_DEBUG} -DDEBUG -Wall")

if(CMAKE_BUILD_TYPE STREQUAL "Debug")
  option(GPROF "Compile with -pg" Off)
  if (GPROF)
    set(CMAKE_C_FLAGS_DEBUG "${CMAKE_C_FLAGS_DEBUG} -pg")
  endif()

  option(GCOV "Enable Code Coverage" Off)
  if (GCOV)
    set(CMAKE_C_FLAGS_DEBUG   "${CMAKE_C_FLAGS_DEBUG}   --coverage")
    set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} --coverage")
  endif()
endif()

set(DEP_AI ON CACHE BOOL "Whether or not to build and link with SQLite AI modules")
if (DEP_AI)
  message(STATUS "AI dependencies enabled")

  function(check_env_for VAR STR)
    string(FIND "$ENV{${VAR}}" "${STR}" IDX)
    if (IDX EQUAL -1)
      message(WARNING "Make sure \"${STR}\" is in your ${VAR}")
    endif()
  endfunction()

  function(check_ai_paths VAR LLAMA)
    check_env_for("${VAR}" "${DEP_INSTALL_PREFIX}/sqlite-vec/lib")
    check_env_for("${VAR}" "${DEP_INSTALL_PREFIX}/sqlite-lembed/lib")
    check_env_for("${VAR}" "${DEP_INSTALL_PREFIX}/llama.cpp/${LLAMA}")
  endfunction()

  if(CYGWIN)
    check_ai_paths("PATH" "bin")
  endif()
endif()

# Only enable C++ if support is found or if llama.cpp is rquired
include(CheckLanguage)
check_language(CXX)
if (CMAKE_CXX_COMPILER OR DEP_AI)
  enable_language(CXX)

  # GCC prior to 11 doesn't have full standard support
  if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS "11")
    set(CMAKE_CXX_COMPILER false)
    if (DEP_AI)
      message(FATAL_ERROR "AI capabilities require GNU C++ version 11 or greater")
    else()
      message(STATUS "Require GNU C++ version 11 or greater: Not compiling C++ sources")
    endif()
  elseif (CMAKE_CXX_COMPILER_ID STREQUAL "Clang" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS "5")
    set(CMAKE_CXX_COMPILER false)
    if (DEP_AI)
      message(FATAL_ERROR "AI capabilities require Clang version 5 or greater")
    else()
      message(STATUS "Require Clang version 5 or greater: not compiling C++ sources")
    endif()
  else()
    # Require C++17
    set(CMAKE_CXX_STANDARD 17)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)

    # Need _XOPEN_SRC
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D_XOPEN_SRC")

    # Define the DEBUG macro when building in debug mode
    set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -DDEBUG -Wall")

    if(CMAKE_BUILD_TYPE STREQUAL "Debug")
      if (GPROF)
        set(CMAKE_CXX_FLAGS_DEBUG "${CMAKE_CXX_FLAGS_DEBUG} -pg")
      endif()
    endif()
  endif()
else()
  set(CMAKE_CXX_COMPILER false)
  message(STATUS "Not compiling C++ sources")
endif()

set(BIN "bin"       CACHE STRING "Directory to install executables at")
set(LIB "lib"       CACHE STRING "Directory to install libraries at")
set(ETC "etc"       CACHE STRING "Directory to install other configuration files at")
set(MAN "share/man" CACHE STRING "Directory to install man pages at")

set(REMOTE_BIN "${BIN}" CACHE STRING "Directory to install remote executables at")
set(REMOTE_LIB "${LIB}" CACHE STRING "Directory to install remote libraries at")
set(REMOTE_MAN "${MAN}" CACHE STRING "Directory to install remote man pages at")

# directory to place dependency licenses into
set(LICENSES "share/licenses") # not modifiable by user

# normally should include licenses of dependencies, but sometimes in
# environments where getting them is not allowed
option(PACKAGE_LICENSES "Whether or not to include dependency license files with packages" On)

# dynamically loaded module extension
if (DARWIN)
  set(EXT "dylib")
elseif (CYGWIN)
  set(EXT "dll.a")
elseif (UNIX)
  set(EXT "so")
endif()

# this is the first CPACK_RPM_PACKAGE_REQUIRES
set(CPACK_RPM_PACKAGE_REQUIRES "sqlite-devel")

# Python3.9+ is required
find_package(Python3 3.9 COMPONENTS Interpreter REQUIRED)
set(Python3_SHEBANG "/usr/bin/env python3" CACHE STRING "Set Python3 shebang")

set(APPEND CPACK_RPM_PACKAGE_REQUIRES "${CPACK_RPM_PACKAGE_REQUIRES}, python(abi) >= 3.9")

# require find_program to return executables with -r+x permissions
if (POLICY CMP0109)
  cmake_policy(SET CMP0109 NEW)
endif()

# find a required executable dependency
function(find_exec_dependency var)
  find_program(${var} NAMES ${ARGN} REQUIRED)
endfunction()

# from coreutils, so should always be available, and if
# found, all other coreutils commands are also available
find_exec_dependency(TRUNCATE truncate)

# not from coreutils, but still very common
find_exec_dependency(AWK    awk gawk)
find_exec_dependency(COLUMN column)
find_exec_dependency(DIFF   colordiff diff)
find_exec_dependency(FIND   find)
find_exec_dependency(FLOCK  flock)
find_exec_dependency(GREP   grep)
find_exec_dependency(PATCH  patch)
if (DARWIN)
  find_exec_dependency(SED   gsed sed)
  find_exec_dependency(STAT  gstat stat) # stat is from coreutils, but macOS/brew installs the GNU version elsewhere
  find_exec_dependency(XATTR xattr)
else()
  find_exec_dependency(SED      sed)
  find_exec_dependency(STAT     stat)
  find_exec_dependency(SETFATTR setfattr)
  find_exec_dependency(GETFATTR getfattr)
endif()

# find compopt for bash_completions and test
# the default bash that comes with macOS does not always have it
# whereas the brew version will, but requires sudo (?) to install
execute_process(COMMAND bash -c "type compopt"
  RESULT_VARIABLE COMPOPT
  OUTPUT_QUIET ERROR_QUIET)
if (COMPOPT EQUAL 0)
  message(STATUS "Found compopt. Bash completions available")
else()
  message(STATUS "compopt not found")
endif()

# Need the PkgConfig module for pkg_search_module
find_package(PkgConfig REQUIRED)

# Tell CMake to search the contrib/cmake directory cmake modules
set(CMAKE_MODULE_PATH ${CMAKE_SOURCE_DIR}/contrib/cmake ${CMAKE_MODULE_PATH})

# Detect and handle xattr.h platform specifics
find_package(XATTR REQUIRED)
message(STATUS "xattr headers located in ${XATTR_INCLUDEDIR}")
set(CPACK_RPM_PACKAGE_REQUIRES "${CPACK_RPM_PACKAGE_REQUIRES}, libattr")
if (XATTR_ATTR_XATTR_HEADER)
   set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -DCONFIG_ATTR_XATTR_H")
   set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DCONFIG_ATTR_XATTR_H")
endif()
if (XATTR_SYS_XATTR_HEADER)
   set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -DCONFIG_SYS_XATTR_H")
   set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DCONFIG_SYS_XATTR_H")
endif()
if (DARWIN)
   set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -DCONFIG_DARWIN_XATTRS")
   set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DCONFIG_DARWIN_XATTRS")
elseif (CYGWIN)
   set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -DCONFIG_CYGWIN_XATTRS")
   set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DCONFIG_CYGWIN_XATTRS")
elseif (UNIX)
   set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -DCONFIG_GNU_XATTRS")
   set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DCONFIG_GNU_XATTRS")
endif()

set(FSANITIZE "" CACHE STRING "Comma separated -fsanitize list")
if (FSANITIZE)
  set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=${FSANITIZE}")
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=${FSANITIZE}")
endif()

# Need pthread
find_package(Threads REQUIRED)

pkg_search_module(PCRE2 STATIC REQUIRED libpcre2-8)
if (CYGWIN)
  set(PCRE2_LIB ${PCRE2_LDFLAGS})
else()
  set(PCRE2_LIB "${PCRE2_LIBRARY_DIRS}/libpcre2-8.a")
endif()
add_definitions(-DPCRE2_CODE_UNIT_WIDTH=8) # needed by external_copy.h

# Download and build all non-system dependencies
set(DEP_DOWNLOAD_PREFIX    "${CMAKE_SOURCE_DIR}/contrib/deps" CACHE PATH   "Location of dependency sources")
set(DEP_BUILD_PREFIX       "${CMAKE_BINARY_DIR}/builds"       CACHE PATH   "Location of dependency builds")
set(DEP_BUILD_THREADS      "1"                                CACHE STRING "Number of build threads")
set(DEP_INSTALL_PREFIX     "${CMAKE_BINARY_DIR}/deps"         CACHE PATH   "Location of dependency binaries")
set(DEP_PATCH_SQLITE3_OPEN OFF                                CACHE BOOL   "Whether or not to patch SQLite3 open")
set(DEP_USE_JEMALLOC       ON                                 CACHE BOOL   "Whether or not to build and link with jemalloc")
set(DEP_OPTIONS --threads "${DEP_BUILD_THREADS}")
if (CMAKE_CXX_COMPILER)
  set(DEP_OPTIONS ${DEP_OPTIONS} --cxx)
endif()
if (DEP_PATCH_SQLITE3_OPEN)
  set(DEP_OPTIONS ${DEP_OPTIONS} --patch-sqlite3-open)
endif()
if (DEP_USE_JEMALLOC)
  # search for installed jemalloc
  pkg_search_module(JEMALLOC jemalloc)
  if (JEMALLOC_FOUND)
    # check if pkg-config --static returned a path
    # either way, store a string to the variable JEMALLOC
    if (EXISTS "${JEMALLOC_STATIC_LINK_LIBRARIES}") # no direct way to check if it is a file?
      set(JEMALLOC "${JEMALLOC_STATIC_LINK_LIBRARIES}")
    else()
      get_filename_component(JEMALLOC_SHARED_EXTENSION "${JEMALLOC_LINK_LIBRARIES}" EXT)
      string(REPLACE "${JEMALLOC_SHARED_EXTENSION}" ".a" JEMALLOC "${JEMALLOC_LINK_LIBRARIES}")
    endif()
  endif()

  # if static jemalloc was found, use it
  # else build/install/link bundled version
  if (EXISTS "${JEMALLOC}") # no direct way to check if it is a file?
    message(STATUS "jemalloc static library located at ${JEMALLOC}")
  else()
    message(STATUS "jemalloc static library not found. Using bundled version.")
    set(DEP_OPTIONS ${DEP_OPTIONS} --jemalloc)
    set(JEMALLOC "${DEP_INSTALL_PREFIX}/jemalloc/lib/libjemalloc.a")
  endif()
endif()
if (DARWIN)
  set(DEP_OPTIONS ${DEP_OPTIONS} --mac)
elseif (CYGWIN)
  set(DEP_OPTIONS ${DEP_OPTIONS} --cygwin)
endif()
if (DEP_AI)
  set(DEP_OPTIONS ${DEP_OPTIONS} --AI)

  # llama.cpp uses OpenMP (not required, but left enabled)
  find_package(OpenMP REQUIRED COMPONENTS C CXX)

  if (DARWIN)
    find_library(ACCELERATE Accelerate REQUIRED)
  endif()

  set(DEP_OPTIONS
    ${DEP_OPTIONS} --OMP "-DOpenMP_ROOT=\"${OpenMP_ROOT}\""
  )
endif()
add_custom_target(install_dependencies ALL COMMAND "${CMAKE_SOURCE_DIR}/contrib/deps/install_deps.sh" ${DEP_OPTIONS} "${DEP_DOWNLOAD_PREFIX}" "${DEP_BUILD_PREFIX}" "${DEP_INSTALL_PREFIX}")

# copy dependencies into packages
if (DARWIN)
  install(DIRECTORY
    "${DEP_INSTALL_PREFIX}/sqlite3/lib/" # keep trailing slash
    DESTINATION "${LIB}"
    COMPONENT Local
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
    PATTERN "libsqlite3.*"
    PATTERN "libsqlite3.*a" EXCLUDE
    PATTERN "pkgconfig" EXCLUDE
  )
  install(DIRECTORY
    "${DEP_INSTALL_PREFIX}/sqlite3/lib/" # keep trailing slash
    DESTINATION "${REMOTE_LIB}"
    COMPONENT Remote
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
    PATTERN "libsqlite3.*"
    PATTERN "libsqlite3.*a" EXCLUDE
    PATTERN "pkgconfig" EXCLUDE
  )
endif()

install(FILES
  "${DEP_INSTALL_PREFIX}/sqlite3-pcre/libsqlite3-pcre.${EXT}"
  DESTINATION "${LIB}"
  COMPONENT Local
  EXCLUDE_FROM_ALL # do not copy if running 'make install'
)
install(FILES
  "${DEP_INSTALL_PREFIX}/sqlite3-pcre/libsqlite3-pcre.${EXT}"
  DESTINATION "${REMOTE_LIB}"
  COMPONENT Remote
  EXCLUDE_FROM_ALL # do not copy if running 'make install'
)

if (PACKAGE_LICENSES)
  install(FILES
    "${CMAKE_BINARY_DIR}/licenses/pcre2-LICENSE.md"
    DESTINATION "${LICENSES}"
    COMPONENT Local
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
  )
  install(FILES
    "${CMAKE_BINARY_DIR}/licenses/pcre2-LICENSE.md"
    DESTINATION "${LICENSES}"
    COMPONENT Remote
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
  )
endif()

if (DEP_AI)
  # copy dependencies into packages
  set(VEC_LINK "${CMAKE_BINARY_DIR}/libvec0.${EXT}")
  set(LEMBED_LINK "${CMAKE_BINARY_DIR}/liblembed0.${EXT}")
  file(CREATE_LINK "vec0.${EXT}" "${VEC_LINK}" SYMBOLIC)
  file(CREATE_LINK "lembed0.${EXT}" "${LEMBED_LINK}" SYMBOLIC)

  install(FILES
    "${DEP_INSTALL_PREFIX}/sqlite-vec/lib/vec0.${EXT}"
    "${DEP_INSTALL_PREFIX}/sqlite-lembed/lib/lembed0.${EXT}"
    "${VEC_LINK}"
    "${LEMBED_LINK}"
    ${OpenMP_omp_LIBRARY}
    DESTINATION "${LIB}"
    COMPONENT Local
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
  )
  if (PACKAGE_LICENSES)
    install(FILES
      "${CMAKE_BINARY_DIR}/licenses/sqlite-vec-LICENSE-APACHE"
      "${CMAKE_BINARY_DIR}/licenses/sqlite-vec-LICENSE-MIT"
      "${CMAKE_BINARY_DIR}/licenses/sqlite-lembed"
      "${CMAKE_BINARY_DIR}/licenses/llama.cpp-LICENSE"
      "${CMAKE_BINARY_DIR}/licenses/openmp-LICENSE.TXT"
      DESTINATION "${LICENSES}"
      COMPONENT Local
      EXCLUDE_FROM_ALL # do not copy if running 'make install'
    )
  endif()
  install(DIRECTORY
    "${DEP_INSTALL_PREFIX}/llama.cpp/lib/" # keep trailing slash
    DESTINATION "${LIB}"
    COMPONENT Local
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
    PATTERN "cmake" EXCLUDE
    PATTERN "pkgconfig" EXCLUDE
  )
  install(FILES
    "${DEP_INSTALL_PREFIX}/sqlite-vec/lib/vec0.${EXT}"
    "${DEP_INSTALL_PREFIX}/sqlite-lembed/lib/lembed0.${EXT}"
    "${VEC_LINK}"
    "${LEMBED_LINK}"
    ${OpenMP_omp_LIBRARY}
    DESTINATION "${REMOTE_LIB}"
    COMPONENT Remote
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
  )
  if (PACKAGE_LICENSES)
    install(FILES
      "${CMAKE_BINARY_DIR}/licenses/sqlite-vec-LICENSE-APACHE"
      "${CMAKE_BINARY_DIR}/licenses/sqlite-vec-LICENSE-MIT"
      "${CMAKE_BINARY_DIR}/licenses/sqlite-lembed"
      "${CMAKE_BINARY_DIR}/licenses/llama.cpp-LICENSE"
      "${CMAKE_BINARY_DIR}/licenses/openmp-LICENSE.TXT"
      DESTINATION "${LICENSES}"
      COMPONENT Remote
      EXCLUDE_FROM_ALL # do not copy if running 'make install'
    )
    endif()
  install(DIRECTORY
    "${DEP_INSTALL_PREFIX}/llama.cpp/lib/" # keep trailing slash
    DESTINATION "${REMOTE_LIB}"
    COMPONENT Remote
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
    PATTERN "cmake" EXCLUDE
    PATTERN "pkgconfig" EXCLUDE
  )
endif()

# Find zlib
pkg_search_module(ZLIB zlib)
if (ZLIB_FOUND)
  message(STATUS "ZLIB headers located in ${ZLIB_INCLUDEDIR}")
  message(STATUS "ZLIB libraries located in ${ZLIB_LIBDIR}")
  set(CPACK_RPM_PACKAGE_REQUIRES "${CPACK_RPM_PACKAGE_REQUIRES}, zlib")
  add_definitions(-DHAVE_ZLIB=1)
else()
  message(STATUS "ZLIB not found.")
endif()

# search for FUSE on Linux, or OSXFUSE on OSX
if (DARWIN)
  pkg_search_module(OSXFUSE osxfuse)
  if (OSXFUSE_FOUND)
    message(STATUS "OSXFUSE headers located in ${OSXFUSE_INCLUDEDIR}")
    message(STATUS "OSXFUSE libraries located in ${OSXFUSE_LIBDIR}")

    set(MY_FUSE_FOUND YES)
    set(MY_FUSE_CFLAGS ${OSXFUSE_CFLAGS})
    set(MY_FUSE_LDFLAGS ${OSXFUSE_LDFLAGS})
    set(MY_FUSE_VERSION ${OSXFUSE_VERSION})
  endif()
elseif (UNIX AND NOT CYGWIN)
  pkg_search_module(FUSE fuse)
  if (FUSE_FOUND)
    message(STATUS "FUSE headers located in ${FUSE_INCLUDEDIR}")
    message(STATUS "FUSE libraries located in ${FUSE_LIBDIR}")

    set(MY_FUSE_FOUND YES)
    set(MY_FUSE_CFLAGS ${FUSE_CFLAGS})
    set(MY_FUSE_LDFLAGS ${FUSE_LDFLAGS})
    set(MY_FUSE_VERSION ${FUSE_VERSION})
  endif()
endif()

if (MY_FUSE_FOUND)
  option(FUSE_BUILD "Build FUSE GUFI tools" ON)
  if (FUSE_BUILD)
    set(CPACK_RPM_PACKAGE_REQUIRES "${CPACK_RPM_PACKAGE_REQUIRES}, fuse-libs")
  else()
    message(STATUS "FUSE found but not building bffuse and bfresultfuse")
  endif()
else()
  message(STATUS "FUSE not found. Not building bffuse and bfresultfuse")
endif()

# Find GPFS
find_library(GPFS_LIB gpfs PATH "/usr/lpp/mmfs/lib")
if (GPFS_LIB)
  message(STATUS "GPFS libraries found")
  option(GPFS_BUILD "Build GPFS GUFI tools" ON)
  if (GPFS_BUILD)
    set(CPACK_RPM_PACKAGE_REQUIRES "${CPACK_RPM_PACKAGE_REQUIRES}, gpfs.base")
  else()
    message(STATUS "GPFS libraries found but not building gpfs code")
  endif()
else()
  message(STATUS "GPFS libraries not found; not building gpfs code")
endif()

# Find DB2
pkg_search_module(DB2 db2)
if (DB2_FOUND)
  message(STATUS "DB2 headers located in ${DB2_INCLUDEDIR}")
  message(STATUS "DB2 libraries located in ${DB2_LIBDIR}")
  option(DB2_BUILD "Build DB2 GUFI tools" ON)
  if (DB2_BUILD)
    set(CPACK_RPM_PACKAGE_REQUIRES "${CPACK_RPM_PACKAGE_REQUIRES}, db2")
  else()
    message(STATUS "DB2 found but not building DB2 tools")
  endif()
else()
  message(STATUS "DB2 not found")
endif()

# everyone includes (-I) these paths, whether or not they need them
set(COMMON_INCLUDES
  ${CMAKE_SOURCE_DIR}/include
  ${XATTR_INCLUDEDIR}
  ${PCRE2_INCLUDEDIR}
  "${DEP_INSTALL_PREFIX}/sqlite3/include"
  "${DEP_INSTALL_PREFIX}/sqlite3-pcre"
)

# set of libraries needed by the final binaries
set(COMMON_LIBRARIES
  GUFI
  "${DEP_INSTALL_PREFIX}/sqlite3-pcre/libsqlite3-pcre.a"
  "${DEP_INSTALL_PREFIX}/sqlite3/lib/libsqlite3.a"
  ${PCRE2_LIB}
)

if (ZLIB_FOUND)
  list(APPEND COMMON_LIBRARIES
    z
  )
endif()

if (DEP_USE_JEMALLOC)
  list(APPEND COMMON_LIBRARIES
    "${JEMALLOC}"
  )

  if (NOT DARWIN AND NOT CYGWIN)
    list(APPEND COMMON_LIBRARIES
      stdc++
    )
  endif()

  if (PACKAGE_LICENSES)
    install(FILES
      "${CMAKE_BINARY_DIR}/licenses/jemalloc-COPYING"
      DESTINATION "${LICENSES}"
      COMPONENT Local
      EXCLUDE_FROM_ALL # do not copy if running 'make install'
    )
    install(FILES
      "${CMAKE_BINARY_DIR}/licenses/jemalloc-COPYING"
      DESTINATION "${LICENSES}"
      COMPONENT Remote
      EXCLUDE_FROM_ALL # do not copy if running 'make install'
    )
    endif()
  install(DIRECTORY
    "${DEP_INSTALL_PREFIX}/jemalloc/lib/" # keep trailing slash
    DESTINATION "${LIB}"
    COMPONENT Local
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
    FILES_MATCHING PATTERN "libjemalloc.${EXT}*"
    PATTERN "pkgconfig" EXCLUDE
  )
  install(DIRECTORY
    "${DEP_INSTALL_PREFIX}/jemalloc/lib/" # keep trailing slash
    DESTINATION "${REMOTE_LIB}"
    COMPONENT Remote
    EXCLUDE_FROM_ALL # do not copy if running 'make install'
    FILES_MATCHING PATTERN "libjemalloc.${EXT}*"
    PATTERN "pkgconfig" EXCLUDE
  )
endif()

list(APPEND COMMON_LIBRARIES
  Threads::Threads
  m
  dl
)

include_directories(${COMMON_INCLUDES})

option(QPTPOOL_SWAP "Whether or not to enable swapping in QueuePerThreadPool" On)
set(QPTPOOL_STACK_SIZE 0 CACHE STRING "QueuePerThreadPool Stack Size")

option(ALLOW_DB_WRITES "Whether or not to allow gufi_query to write to databases" On)

# use statx if it is available
include(CheckSymbolExists)
set(CMAKE_REQUIRED_DEFINITIONS "-D_GNU_SOURCE")
check_symbol_exists(statx "sys/stat.h" HAVE_STATX)

if (HAVE_STATX)
  add_definitions(-D_GNU_SOURCE -DHAVE_STATX=1)
  message(STATUS "Using statx(2) for tree traversal")
else()
  message(STATUS "statx(2) not found. Falling back to lstat(2).")
endif()

if (NOT DARWIN)
  set(CPACK_PACKAGING_INSTALL_PREFIX "/usr")
endif()

# add flags for AI dependencies
function(add_ai target vec_basename lembed_basename)
  if (DARWIN)
    set(LLAMA_LIB "lib")
  elseif (CYGWIN)
    set(LLAMA_LIB "bin")
  else (UNIX)
    set(LLAMA_LIB "lib")
  endif()

  if (DEP_AI)
    target_include_directories("${target}" SYSTEM PUBLIC "${DEP_INSTALL_PREFIX}/sqlite-vec/include")
    target_include_directories("${target}" SYSTEM PUBLIC "${DEP_INSTALL_PREFIX}/sqlite-lembed/include")
    target_include_directories("${target}" SYSTEM PUBLIC "${DEP_INSTALL_PREFIX}/llama.cpp/include")

    target_compile_definitions("${target}" PUBLIC -DHAVE_AI=1)

    # link libraries
    target_link_libraries("${target}"
      "${DEP_INSTALL_PREFIX}/sqlite-vec/lib/${vec_basename}"
      "${DEP_INSTALL_PREFIX}/sqlite-lembed/lib/${lembed_basename}"
      -L"${DEP_INSTALL_PREFIX}/llama.cpp/lib" llama ggml-cpu ggml-base ggml OpenMP::OpenMP_C
    )

    if (CYGWIN)
      target_link_libraries("${target}"
        -L"${DEP_INSTALL_PREFIX}/sqlite3/lib" sqlite3 # only needed to make sure definitions exist - not actually linked?
      )
    endif()

    if (DARWIN)
      target_link_libraries("${target}"
        ${ACCELERATE}
        ${METAL}
      )
    endif()

    # make install
    set_property(TARGET "${target}" APPEND PROPERTY BUILD_RPATH   "${DEP_INSTALL_PREFIX}/sqlite-vec/lib")
    set_property(TARGET "${target}" APPEND PROPERTY BUILD_RPATH   "${DEP_INSTALL_PREFIX}/sqlite-lembed/lib")
    set_property(TARGET "${target}" APPEND PROPERTY BUILD_RPATH   "${DEP_INSTALL_PREFIX}/llama.cpp/${LLAMA_LIB}")
    if (DARWIN)
      # Installed executables are in bin/ and libraries are in lib/.
      set_property(TARGET "${target}" APPEND PROPERTY INSTALL_RPATH "@loader_path/../lib")
      # Installed modules, such as gufi_vt, are alongside their dependencies.
      set_property(TARGET "${target}" APPEND PROPERTY INSTALL_RPATH "@loader_path")
    else()
      set_property(TARGET "${target}" APPEND PROPERTY INSTALL_RPATH "${DEP_INSTALL_PREFIX}/sqlite-vec/lib")
      set_property(TARGET "${target}" APPEND PROPERTY INSTALL_RPATH "${DEP_INSTALL_PREFIX}/sqlite-lembed/lib")
      set_property(TARGET "${target}" APPEND PROPERTY INSTALL_RPATH "${DEP_INSTALL_PREFIX}/llama.cpp/${LLAMA_LIB}")
    endif()

    # package install (all libraries go to the same install path)
    set_property(TARGET "${target}" APPEND PROPERTY INSTALL_RPATH "${CPACK_PACKAGING_INSTALL_PREFIX}/lib")
  endif()
endfunction()

# get the architecture of this machine
# assumes that we are not cross compiling
execute_process(COMMAND uname -m OUTPUT_VARIABLE ARCH
  OUTPUT_STRIP_TRAILING_WHITESPACE
  COMMAND_ERROR_IS_FATAL ANY)

# enable "make test"
enable_testing()

# configuration files
add_subdirectory(config)

# build the core executables
add_subdirectory(src)

# build the core scripts
add_subdirectory(scripts)

# build documentation
add_subdirectory(docs)

# build contrib executables
add_subdirectory(contrib)

# recurse down into the test subdirectory
add_subdirectory(test)

# copy examples
add_subdirectory(examples)

#
# Generate Packages
#

# These variables have to be set before include(CPack)
set(CPACK_PACKAGE_NAME "GUFI")
set(CPACK_PACKAGE_VENDOR "LANL")
set(CPACK_PACKAGE_VERSION_MAJOR ${GUFI_VERSION_MAJOR})
set(CPACK_PACKAGE_VERSION_MINOR ${GUFI_VERSION_MINOR})
set(CPACK_PACKAGE_VERSION_PATCH ${GUFI_VERSION_PATCH})
set(CPACK_PACKAGE_DESCRIPTION "Grand Unified File Index")
set(CPACK_PACKAGE_HOMEPAGE_URL "https://github.com/mar-file-system/GUFI")

set(CPACK_MONOLITHIC_INSTALL Off)
set(CPACK_COMPONENTS_ALL Local Remote)

if (DARWIN)
  # Generate PKG
  find_program(PRODUCTBUILD productbuild)
  if (PRODUCTBUILD)
    message(STATUS "Found productbuild: ${PRODUCTBUILD}")
    set(CPACK_GENERATOR "productbuild")
    set(CPACK_PRODUCTBUILD_COMPONENT_INSTALL On)
    cmake_policy(SET CMP0161 NEW) # https://cmake.org/cmake/help/latest/cpack_gen/productbuild.html#variable:CPACK_PRODUCTBUILD_DOMAINS
    set(CPACK_PRODUCTBUILD_DOMAINS_USER TRUE)
    set(CPACK_RESOURCE_FILE_README "${CMAKE_BINARY_DIR}/contrib/CI/pkg_readme.txt")
    include(CPack)
  endif()
elseif (CYGWIN)
elseif (UNIX)
  # Generate RPMs
  find_program(RPMBUILD rpmbuild)
  if (RPMBUILD)
    message(STATUS "Found rpmbuild: ${RPMBUILD}")
    set(CPACK_GENERATOR "RPM")
    set(CPACK_RPM_COMPONENT_INSTALL On)
    set(CPACK_RPM_PACKAGE_AUTOREQ Off)
    set(CPACK_RPM_PACKAGE_NAME "GUFI") # do not delete
    set(CPACK_RPM_PACKAGE_LICENSE "BSD/LANL")
    set(CPACK_RPM_POST_INSTALL_SCRIPT_FILE "${CMAKE_BINARY_DIR}/contrib/CI/rpm_post_install.sh")
    set(CPACK_RPM_PRE_UNINSTALL_SCRIPT_FILE "${CMAKE_BINARY_DIR}/contrib/CI/rpm_pre_uninstall.sh")

    if (DEP_AI)
      if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        set(EXTRA_DEPS ", libgomp")
      elseif (CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
        set(EXTRA_DEPS ", libomp")
      else ()
        message(WARNING "Please ensure OpenMP is available")
      endif()
    endif()

    set(CPACK_RPM_PACKAGE_REQUIRES "${CPACK_RPM_PACKAGE_REQUIRES} ${EXTRA_DEPS}")
    set(CPACK_RPM_PACKAGE_RELOCATABLE On)
    set(CPACK_RPM_PACKAGE_ARCHITECTURE "${ARCH}")

    # this is the primary RPM
    set(CPACK_RPM_Local_FILE_NAME "gufi-${GUFI_VERSION}.${ARCH}.rpm")
    set(CPACK_RPM_Local_PACKAGE_AUTOREQ Off)
    set(CPACK_RPM_Local_PACKAGE_NAME "GUFI")
    set(CPACK_RPM_Local_PACKAGE_SUMMARY "GUFI RPM")

    # this RPM contains files for accessing actual implementation on remote machine
    set(CPACK_RPM_Remote_FILE_NAME "gufi-remote-${GUFI_VERSION}.${ARCH}.rpm")
    set(CPACK_RPM_Remote_PACKAGE_NAME "GUFI-Remote")
    set(CPACK_RPM_Remote_PACKAGE_REQUIRES "python(abi) >= 3.9, openssh")
    set(CPACK_RPM_Remote_PACKAGE_SUMMARY "GUFI Remote RPM")

    # Turn off build-id link creation by RPM to manually control
    # Also need to keep shebang templating
    set(CPACK_RPM_SPEC_MORE_DEFINE
      "%global _build_id_links none\n%global _missing_build_ids_terminate_build 0\n%undefine __brp_mangle_shebangs\n%global __brp_check_rpaths %{nil}"
    )

    # Generate source RPM
    set(CPACK_SOURCE_PACKAGE_FILE_NAME "gufi-${GUFI_VERSION}")
    set(CPACK_SOURCE_IGNORE_FILES "${CMAKE_BINARY_DIR}/" "${CMAKE_SOURCE_DIR}/.git/" "${CMAKE_SOURCE_DIR}/.github/" "${CMAKE_SOURCE_DIR}/.gitignore")

    include(CPack)
  else()
    message(STATUS "rpmbuild not found. 'make package' will not be available.")
  endif()
endif()
