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



include(CheckSymbolExists)
check_symbol_exists(localtime_r "time.h" LOCALTIME_R)
check_symbol_exists(openat2 "fcntl.h" HAVE_OPENAT2)
check_symbol_exists(RESOLVE_NO_SYMLINKS "linux/openat2.h" HAVE_RESOLVE_NO_SYMLINKS)

# create the GUFI library, which contains all of the common source files
set(GUFI_SOURCES
  BottomUp.c
  OutputBuffers.c
  QueuePerThreadPool.c
  SinglyLinkedList.c
  addqueryfuncs.c
  bf.c
  compress.c
  dbutils.c
  debug.c
  descend.c
  external_attach.c
  external_copy.c
  gufi_vt.c
  histogram.c
  index.c
  outfiles.c
  path_list.c
  plugin.c
  popen_argv.c
  print.c
  rollup.c
  run_vt.c
  str.c
  template_db.c
  trace.c
  trie.c
  utils.c
  xattrs.c
)

if (QPTPOOL_SWAP)
  list(APPEND GUFI_SOURCES
    swap.c
  )
endif()

add_library(GUFI STATIC ${GUFI_SOURCES})
add_dependencies(GUFI install_dependencies)
target_compile_definitions(GUFI PUBLIC SQLITE_CORE)
if (QPTPOOL_SWAP)
  target_compile_definitions(GUFI PUBLIC QPTPOOL_SWAP)
endif()
if (QPTPOOL_STACK_SIZE)
  set_source_files_properties(QueuePerThreadPool.c PROPERTIES COMPILE_FLAGS -DQPTPOOL_STACK_SIZE="${QPTPOOL_STACK_SIZE}")
endif()
if (LOCALTIME_R)
  set_source_files_properties(addqueryfuncs.c PROPERTIES COMPILE_FLAGS -DLOCALTIME_R)
endif()
if (HAVE_OPENAT2 AND HAVE_RESOLVE_NO_SYMLINKS)
  target_compile_definitions(GUFI PUBLIC HAVE_OPENAT2)
endif()
set_source_files_properties(bf.c PROPERTIES COMPILE_FLAGS -DGUFI_VERSION="${VERSION_STRING}")

#If the GPFS library exists, build the gpfs scan tool
if (GPFS_LIB AND GPFS_BUILD)
  include_directories("/usr/lpp/mmfs/include")
  add_executable(gpfs_inode_scan_partitioned gpfs_inode_scan_partitioned.c)
  target_link_libraries(gpfs_inode_scan_partitioned ${GPFS_LIB} ${COMMON_LIBRARIES})
endif()

# This function builds C executables using the provided file names
# (SOURCE is an optional argument, so it does not show up in the
# arguments list).
#
# PATH is the installation directory.
#
# There will be duplicate targets if two files share the same name.
#
# ex:
#     build_and_install(bin TRUE file1.c file2.cpp)
#        -> compiles file1.c   into file1
#        -> compiles file2.cpp into file2
#        -> installs file1 and file2 into bin
#
function(build_and_install_one PATH LINK_GUFI TARGET)
  # create the target for building the executable
  add_executable(${TARGET} ${ARGN})

  # link GUFI libraries if needed
  if (LINK_GUFI)
    target_link_libraries(${TARGET} ${COMMON_LIBRARIES})
    add_dependencies(${TARGET} GUFI)
  endif()

  # install the executable
  install(TARGETS ${TARGET} DESTINATION "${PATH}" COMPONENT Local)
endfunction()

function(build_and_install PATH LINK_GUFI)
  foreach(SOURCE ${ARGN})
    # get the filename only (no path or extension)
    string(REGEX REPLACE "\\.[^.]*$" "" TARGET ${SOURCE})
    build_and_install_one("${PATH}" "${LINK_GUFI}" "${TARGET}" "${SOURCE}")
  endforeach()
endfunction()

# build and install the binaries that need to link with GUFI
set(C_SOURCES
  dfw.c
  gufi_dir2index.c
  gufi_dir2trace.c
  gufi_index2dir.c
  gufi_rollup.c
  gufi_rollup_topdown.c
  gufi_sqlite3.c          # simple wrapper around sqlite3 to enable GUFI modifications
  gufi_top_info.c
  gufi_trace2dir.c
  gufi_trace2index.c
  gufi_treesummary.c
  gufi_treesummary_all.c
  gufi_unrollup.c
  parallel_cpr.c
  parallel_find.c
  parallel_rmr.c
)

# build the C executables
build_and_install("${BIN}" TRUE ${C_SOURCES})

set_property(TARGET gufi_dir2index PROPERTY ENABLE_EXPORTS TRUE)

# this is the gufi_stat binary that operates on indexes directly
build_and_install_one("${BIN}" TRUE gufi_stat_bin gufi_stat.c)

# gufi_sqlite3 loads AI extensions
target_sources(gufi_sqlite3 PRIVATE extensions.c)
add_ai(gufi_sqlite3 "libsqlite_vec0.a" "libsqlite_lembed0.a")

# gufi_query is split up into multiple files
add_library(gufi_query_lib OBJECT
  extensions.c
  gufi_query/PoolArgs.c
  gufi_query/aggregate.c
  gufi_query/external_attach.c
  gufi_query/gqw.c
  gufi_query/handle_sql.c
  gufi_query/process_queries.c
  gufi_query/processdir.c
  gufi_query/query.c
  gufi_query/query_replacement.c
  gufi_query/query_user_strs.c
  gufi_query/spread_tree.c
  run_vt.c
)

add_dependencies(gufi_query_lib GUFI)
target_compile_definitions(gufi_query_lib PUBLIC SQLITE_CORE)
add_ai(gufi_query_lib "libsqlite_vec0.a" "libsqlite_lembed0.a")

build_and_install_one("${BIN}" TRUE gufi_query
  gufi_query/main.c
  $<TARGET_OBJECTS:gufi_query_lib>
)

add_ai(gufi_query "libsqlite_vec0.a" "libsqlite_lembed0.a")

if (ALLOW_DB_WRITES)
  target_compile_definitions(gufi_query PUBLIC ALLOW_DB_WRITES=1)
endif()

set_property(TARGET gufi_query PROPERTY ENABLE_EXPORTS TRUE)

# build custom SQLite virtual tables
add_library(run_vt_core OBJECT
  run_vt.c
)

add_dependencies(run_vt_core install_dependencies)

# Compile the embedded copy to share gufi_vt's SQLite API pointer.
target_compile_definitions(run_vt_core PRIVATE RUN_VT_EMBEDDED)
set_target_properties(run_vt_core PROPERTIES POSITION_INDEPENDENT_CODE ON)

add_library(gufi_vt MODULE
  gufi_vt.c

  # have to recompile with -fPIC
  QueuePerThreadPool.c
  SinglyLinkedList.c
  addqueryfuncs.c
  bf.c
  dbutils.c
  debug.c
  extensions.c
  external_attach.c
  external_copy.c
  histogram.c
  path_list.c
  plugin.c
  popen_argv.c
  str.c
  template_db.c
  trie.c
  utils.c
  xattrs.c
  $<TARGET_OBJECTS:run_vt_core>
)
set_property(TARGET gufi_vt PROPERTY PREFIX "")

if (DARWIN)
  # https://gitlab.kitware.com/cmake/cmake/-/issues/21189
  set_property(TARGET gufi_vt PROPERTY SUFFIX ".${EXT}")
endif()

add_dependencies(gufi_vt install_dependencies)
target_link_libraries(gufi_vt
  # libsqlite3 needs to be linked in order to get sqlite3_initialize
  # and sqlite3_shutdown
  "${DEP_INSTALL_PREFIX}/sqlite3/lib/libsqlite3.${EXT}"

  # libsqlite3-pcre needs to be installed manually (since it does not
  # have a package) in order for gufi_vt to be usable if using rpm
  # installed files
  "${DEP_INSTALL_PREFIX}/sqlite3-pcre/libsqlite3-pcre.${EXT}"
  ${PCRE2_LIB}
)

set_property(TARGET gufi_vt APPEND PROPERTY BUILD_RPATH   "${DEP_INSTALL_PREFIX}/sqlite3/lib")
set_property(TARGET gufi_vt APPEND PROPERTY BUILD_RPATH   "${DEP_INSTALL_PREFIX}/sqlite3-pcre")
if (DARWIN)
  set_property(TARGET gufi_vt APPEND PROPERTY INSTALL_RPATH "@loader_path")
else()
  set_property(TARGET gufi_vt APPEND PROPERTY INSTALL_RPATH "${DEP_INSTALL_PREFIX}/sqlite3/lib")
  set_property(TARGET gufi_vt APPEND PROPERTY INSTALL_RPATH "${DEP_INSTALL_PREFIX}/sqlite3-pcre")
endif()
set_property(TARGET gufi_vt APPEND PROPERTY INSTALL_RPATH "${CPACK_PACKAGING_INSTALL_PREFIX}/${LIB}")  # package install
set_property(TARGET gufi_vt APPEND PROPERTY INSTALL_RPATH "${CPACK_PACKAGING_INSTALL_PREFIX}/${REMOTE_LIB}")  # package install

if (DEP_AI)
  if (DARWIN)
    set(AI_EXT "dylib")
  elseif (CYGWIN)
    set(AI_EXT "dll")
  elseif (UNIX)
    set(AI_EXT "so")
  endif()
endif()

add_ai(gufi_vt "libvec0.${AI_EXT}" "liblembed0.${AI_EXT}")

install(TARGETS gufi_vt DESTINATION "${LIB}" COMPONENT Local)
install(TARGETS gufi_vt DESTINATION "${REMOTE_LIB}" COMPONENT Remote EXCLUDE_FROM_ALL)

add_library(run_vt MODULE
  run_vt.c
)
set_property(TARGET run_vt PROPERTY PREFIX "")
add_dependencies(run_vt install_dependencies)
if (DARWIN)
  # https://gitlab.kitware.com/cmake/cmake/-/issues/21189
  set_property(TARGET run_vt PROPERTY SUFFIX ".${EXT}")
endif()
install(TARGETS run_vt DESTINATION "${LIB}" COMPONENT Local)

# build find_outliers
build_and_install_one("${BIN}" TRUE gufi_find_outliers
  gufi_find_outliers/main.c

  gufi_find_outliers/DirData.c
  gufi_find_outliers/OutlierWork.c
  gufi_find_outliers/get_subdirs.c
  gufi_find_outliers/handle_columns.c
  gufi_find_outliers/handle_db.c
  gufi_find_outliers/processdir.c
)

# build incremental update
build_and_install_one("${BIN}" TRUE gufi_incremental_update
  gufi_incremental_update/main.c

  gufi_incremental_update/PoolArgs.c
  gufi_incremental_update/aggregate.c
  gufi_incremental_update/find_suspects.c
  gufi_incremental_update/gen_index_snapshot.c
  gufi_incremental_update/incremental_update.c
  gufi_incremental_update/parking_lot.c
  gufi_incremental_update/reindex_dir.c
  gufi_incremental_update/snapshot.c
)

# only build bffuse and bfresultfuse if FUSE is found
if (MY_FUSE_FOUND AND FUSE_BUILD)
  # remove the semicolons that get added
  string(REPLACE ";" " " MY_FUSE_CFLAGS "${MY_FUSE_CFLAGS}")
  string(REPLACE ";" " " MY_FUSE_LDFLAGS "${MY_FUSE_LDFLAGS}")

  # create the bffuse executable
  add_executable(bffuse bffuse.c)
  set_property(TARGET bffuse PROPERTY COMPILE_FLAGS "${MY_FUSE_CFLAGS}")
  target_link_libraries(bffuse ${COMMON_LIBRARIES} ${MY_FUSE_LDFLAGS})

  # create the bfresultfuse executable
  add_executable(bfresultfuse bfresultfuse.c)
  set_property(TARGET bfresultfuse PROPERTY COMPILE_FLAGS "${MY_FUSE_CFLAGS}")
  target_link_libraries(bfresultfuse ${COMMON_LIBRARIES} ${MY_FUSE_LDFLAGS})

  # install the fuse binaries in ${CMAKE_INSTALL_PREFIX}/${BIN}
  install(TARGETS bffuse bfresultfuse DESTINATION "${BIN}" COMPONENT Local)
endif()

# only build db2 sources if db2 is found
if (DB2_FOUND AND DB2_BUILD)
  string(REPLACE ";" " " DB2_CFLAGS "${DB2_CFLAGS}")
  string(REPLACE ";" " " DB2_LDFLAGS "${DB2_LDFLAGS}")
endif()
