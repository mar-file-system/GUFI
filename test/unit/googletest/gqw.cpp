/*
This file is part of GUFI, which is part of MarFS, which is released
under the BSD license.


Copyright (c) 2017, Los Alamos National Security (LANS), LLC
All rights reserved.

Redistribution and use in source and binary forms, with or without modification,
are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
list of conditions and the following disclaimer.

2. Redistributions in binary form must reproduce the above copyright notice,
this list of conditions and the following disclaimer in the documentation and/or
other materials provided with the distribution.

3. Neither the name of the copyright holder nor the names of its contributors
may be used to endorse or promote products derived from this software without
specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
*/


#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include "bf.h"

#ifdef __cplusplus
extern "C" {
#endif
#include "gufi_query/gqw.h"
#ifdef __cplusplus
}
#endif

TEST(new_gqw_with_name, dt_lnk_stat_failure) {
    // DT_LNK with a non-existent symlink target should fail stat_wrapper
    char root[] = "XXXXXX";
    ASSERT_NE(mkdtemp(root), nullptr);

    char link_path[] = "XXXXXX/link";
    memcpy(link_path, root, 6);
    ASSERT_EQ(symlink("nonexistent_target", link_path), 0);

    struct dirent entry;
    entry.d_type = DT_LNK;

    EXPECT_EQ(new_gqw_with_name(link_path, 11, "", 0, &entry,
                                nullptr, 0, nullptr), nullptr);

    EXPECT_EQ(unlink(link_path), 0);
    EXPECT_EQ(remove(root), 0);
}

TEST(new_gqw_with_name, try_skip_stat_failure) {
    // DT_UNKNOWN with a non-existent path should fail try_skip_stat
    char root[] = "XXXXXX";
    ASSERT_NE(mkdtemp(root), nullptr);

    char nonexistent_path[] = "XXXXXX/nonexistent";
    memcpy(nonexistent_path, root, 6);

    struct dirent entry;
    entry.d_type = DT_UNKNOWN;

    EXPECT_EQ(new_gqw_with_name(nonexistent_path, 18, "", 0,
                                &entry, nullptr, 0, nullptr), nullptr);

    EXPECT_EQ(remove(root), 0);
}

TEST(new_gqw_with_name, non_empty_basename) {
    // Non-empty basename should enter the basename_len block and call sqlite_uri_path
    char root[] = "XXXXXX";
    ASSERT_NE(mkdtemp(root), nullptr);

    char subdir_path[] = "XXXXXX/subdir";
    memcpy(subdir_path, root, 6);
    ASSERT_EQ(mkdir(subdir_path, S_IRWXU), 0);

    struct dirent entry;
    entry.d_type = DT_DIR;

    gqw_t *gqw = new_gqw_with_name(root, 6, "subdir", 6, &entry,
                                   nullptr, 0, nullptr);
    ASSERT_NE(gqw, nullptr);
    EXPECT_STREQ(gqw->sqlite3_name, "/subdir");

    free(gqw);
    EXPECT_EQ(rmdir(subdir_path), 0);
    EXPECT_EQ(remove(root), 0);
}
