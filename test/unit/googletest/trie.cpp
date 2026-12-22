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
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF
LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE
OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF
ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.


From Los Alamos National Security, LLC:
LA-CC-15-039

Copyright (c) 2017, Los Alamos National Security, LLC All rights reserved.
Copyright 2017. Los Alamos National Security, LLC. This software was produced
under U.S. Government contract DE-AC52-06NA25396 for Los Alamos National
Laboratory (LANL), which is operated by Los Alamos National Security, LLC for
the U.S. Department of Energy. The U.S. Government has rights to use,
reproduce, and distribute this software.  NEITHER THE GOVERNMENT NOR LOS
ALAMOS NATIONAL SECURITY, LLC MAKES ANY WARRANTY, EXPRESS OR IMPLIED, OR
ASSUMES ANY LIABILITY FOR THE USE OF THIS SOFTWARE.  If software is
modified to produce derivative works, such modified software should be
clearly marked, so as not to confuse it with the version available from
LANL.

THIS SOFTWARE IS PROVIDED BY LOS ALAMOS NATIONAL SECURITY, LLC AND CONTRIBUTORS
"AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO,
THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
ARE DISCLAIMED. IN NO EVENT SHALL LOS ALAMOS NATIONAL SECURITY, LLC OR
CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL,
EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT
OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING
IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
OF SUCH DAMAGE.
*/



#include <gtest/gtest.h>

#include "trie.h"

const char str[] = "0123";
const std::size_t str_len = strlen(str);
const std::size_t sub_len = str_len / 2;

TEST(trie, alloc_free) {
    trie_t *root = trie_alloc();
    ASSERT_NE(root, nullptr);

    trie_free(root);
}

TEST(trie, insert_nullptr) {
    trie_t *root = trie_alloc();
    ASSERT_NE(root, nullptr);

    EXPECT_NO_THROW(trie_insert(nullptr, nullptr,       0, nullptr, nullptr));
    EXPECT_NO_THROW(trie_insert(root,    nullptr,       0, nullptr, nullptr));
    EXPECT_NO_THROW(trie_insert(nullptr, (char *) root, 0, nullptr, nullptr));

    trie_free(root);
}

TEST(trie, insert_empty) {
    const char buf[] = "";

    trie_t *root = trie_alloc();
    ASSERT_NE(root, nullptr);

    trie_insert(root, buf, 0, nullptr, [](void *) {});
    EXPECT_EQ(trie_search(root, buf, 0, nullptr), 1);

    // replace previous value, running user free fucntion
    trie_insert(root, buf, 0, nullptr,  nullptr);
    EXPECT_EQ(trie_search(root, buf, 0, nullptr), 1);

    trie_free(root);
}

TEST(trie, search) {
    trie_t *root = trie_alloc();
    ASSERT_NE(root, nullptr);

    trie_insert(root, str, 4, nullptr,  nullptr);
    EXPECT_EQ(trie_search(root,    str,     4, nullptr), 1);

    EXPECT_EQ(trie_search(nullptr, str,     4, nullptr), 0);
    EXPECT_EQ(trie_search(root,    nullptr, 0, nullptr), 0);

    trie_free(root);
}

TEST(trie, delete) {
    trie_t *root = trie_alloc();
    ASSERT_NE(root, nullptr);

    EXPECT_EQ(trie_delete(nullptr, nullptr, 0), 0);
    EXPECT_EQ(trie_delete(nullptr, str,     0), 0);
    EXPECT_EQ(trie_delete(root,    nullptr, 0), 0);
    EXPECT_EQ(trie_delete(root,    str,     0), 0);

    /* delete a nonexistent string before inserting */
    EXPECT_EQ(trie_delete(root, str, str_len), 0);
    EXPECT_NE(root, nullptr);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 0);

    {
        /* insert long string and sub string */
        trie_insert(root, str, str_len, nullptr, nullptr);
        trie_insert(root, str, sub_len, nullptr, nullptr);
        EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);
        EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 1);

        /* longer string is deleted, but the shorter string remains */
        EXPECT_EQ(trie_delete(root, str, str_len), 0);
        EXPECT_NE(root, nullptr);
        EXPECT_EQ(trie_search(root, str, str_len, nullptr), 0);
        EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 1);
    }

    {
        /* insert long string and sub string */
        trie_insert(root, str, str_len, nullptr, nullptr);
        trie_insert(root, str, sub_len, nullptr, [](void *) {});
        EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);
        EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 1);

        /* shorter string is deleted, but the longer string remains */
        EXPECT_EQ(trie_delete(root, str, sub_len), 0);
        EXPECT_NE(root, nullptr);

        /* insert and remove sub string again without a free user function */
        trie_insert(root, str, sub_len, nullptr, nullptr);
        EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 1);
        EXPECT_EQ(trie_delete(root, str, sub_len), 0);

        EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);
        EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 0);
    }

    /* deleteing the remaining long string deletes the entire chain */
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);
    EXPECT_EQ(trie_delete(root, str, str_len), 1);
    EXPECT_NE(root, nullptr);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 0);

    /* delete a nonexistent string after deleting */
    EXPECT_EQ(trie_delete(root, str, str_len), 0);
    EXPECT_NE(root, nullptr);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 0);

    /* delete a prefix that is not a complete word */
    trie_insert(root, str, str_len, nullptr, nullptr);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);
    EXPECT_EQ(trie_delete(root, str, 1), 0);
    EXPECT_NE(root, nullptr);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);
    EXPECT_EQ(trie_search(root, str, 1, nullptr), 0);

    /* delete one of two strings sharing a prefix; parent keeps other child */
    const char str2[] = "0124";
    trie_insert(root, str2, strlen(str2), nullptr, nullptr);
    EXPECT_EQ(trie_search(root, str2, strlen(str2), nullptr), 1);
    EXPECT_EQ(trie_delete(root, str, str_len), 0);
    EXPECT_NE(root, nullptr);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 0);
    EXPECT_EQ(trie_search(root, str2, strlen(str2), nullptr), 1);

    trie_free(root);
}

TEST(trie, substring) {
    trie_t *root = trie_alloc();
    ASSERT_NE(root, nullptr);

    trie_insert(root, str, sub_len, nullptr, nullptr);
    EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 1);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 0);

    trie_insert(root, str, str_len, nullptr, nullptr);
    EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 1);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);

    trie_free(root);

    root = trie_alloc();
    ASSERT_NE(root, nullptr);

    trie_insert(root, str, str_len, nullptr, nullptr);
    EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 0);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);

    trie_insert(root, str, sub_len, nullptr, nullptr);
    EXPECT_EQ(trie_search(root, str, sub_len, nullptr), 1);
    EXPECT_EQ(trie_search(root, str, str_len, nullptr), 1);

    trie_free(root);
}

TEST(trie, user_data) {
    int count = 0;

    trie_t *root = trie_alloc();
    ASSERT_NE(root, nullptr);

    trie_insert(root, str, str_len, &count,
                [](void *ptr) {
                    int *i = (int *) ptr;
                    (*i)++;
                });

    // find the pointer
    void *ptr = nullptr;
    EXPECT_EQ(trie_search(root, str, str_len, &ptr), 1);
    EXPECT_EQ(ptr, &count);

    // substring is not found
    ptr = nullptr;
    EXPECT_EQ(trie_search(root, str, sub_len, &ptr), 0);
    EXPECT_EQ(count, 0);
    EXPECT_EQ(ptr, nullptr);

    // insert sub to have user data in intermediate node
    trie_insert(root, str, sub_len, &count, [](void *) {});

    // delete str first to trigger "have children" branch
    trie_delete(root, str, str_len);

    // triggers "no children" branch
    trie_delete(root, str, sub_len);

    EXPECT_EQ(count, 1);

    trie_free(root);

    // already freed, so should not increment again
    EXPECT_EQ(count, 1);
}
