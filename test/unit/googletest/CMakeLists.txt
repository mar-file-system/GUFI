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



# https://github.com/hpc/hxhim/blob/master/test/CMakeLists.txt

include(CheckLanguage)

if (CMAKE_CXX_COMPILER)
  configure_file(valgrind.suppressions valgrind.suppressions COPYONLY)

  include_directories("${DEP_INSTALL_PREFIX}/googletest/include")
  set(TEST_SRC
    OutputBuffers.cpp
    PoolArgs.cpp
    QueuePerThreadPool.cpp
    SinglyLinkedList.cpp
    bf.cpp
    compress.cpp
    debug.cpp
    gqw.cpp
    handle_sql.cpp
    plugin.cpp
    popen_argv.cpp
    print.cpp
    query_user_str.cpp
    rollup.cpp
    str.cpp
    template_db.cpp
    trace.cpp
    trie.cpp
    xattrs.cpp
  )

  if (QPTPOOL_SWAP)
    list(APPEND TEST_SRC
      swap.cpp
    )
  endif()

  if (NOT CYGWIN)
    list(APPEND TEST_SRC
      addqueryfuncs.cpp
      histogram.cpp
    )
  endif()

  # these test files use CMake variables
  set(NEED_PATH
    BottomUp.cpp
    aggregate.cpp
    dbutils.cpp
    descend.cpp
    path_list.cpp
    utils.cpp
  )

  if (NOT CYGWIN)
    list(APPEND NEED_PATH
      external_attach.cpp
    )
  endif()

  foreach(SRC ${NEED_PATH})
    configure_file("${SRC}.in" "${SRC}" @ONLY)
    list(APPEND TEST_SRC
      "${CMAKE_CURRENT_BINARY_DIR}/${SRC}"
    )
  endforeach()

  add_executable(unit_tests main.cpp ${TEST_SRC} $<TARGET_OBJECTS:gufi_query_lib>)
  if (CYGWIN)
    target_compile_definitions(unit_tests PUBLIC _GNU_SOURCE)
  endif()
  # cannot figure out if directories exist at configure time because
  # neither will exist the first time until after googletest is
  # compiled and installed
  target_link_libraries(unit_tests -L"${DEP_INSTALL_PREFIX}/googletest/lib" -L"${DEP_INSTALL_PREFIX}/googletest/lib64" gtest ${COMMON_LIBRARIES})
  add_dependencies(unit_tests install_dependencies)
  add_ai(unit_tests "libsqlite_vec0.a" "libsqlite_lembed0.a")

  add_test(NAME unit_tests COMMAND "${CMAKE_CURRENT_BINARY_DIR}/unit_tests" --gtest_shuffle
    WORKING_DIRECTORY "${TEST_WORKING_DIRECTORY}")
  if (CYGWIN)
    if (DEP_AI)
      set_property(TEST unit_tests APPEND PROPERTY ENVIRONMENT "PATH=${DEP_INSTALL_PREFIX}/llama.cpp/bin:$ENV{PATH}")
    endif()
  endif()
  if (FSANITIZE)
    set_property(TEST unit_tests APPEND PROPERTY ENVIRONMENT "ASAN_OPTIONS=allocator_may_return_null=1")
    set_property(TEST unit_tests APPEND PROPERTY ENVIRONMENT "TSAN_OPTIONS=allocator_may_return_null=1")
  endif()
  set_property(TEST unit_tests APPEND PROPERTY LABELS "unit")
endif()
