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



#include <cstdlib>
#include <fcntl.h>
#include <unistd.h>

#include <gtest/gtest.h>
#include <sqlite3.h>

#include "dbutils.h"
#include "rollup.h"
#include "str.h"

/* permission bitmasks used across multiple check_pair_permissions tests */
/* 500 */
static const mode_t PERM_OWNER_RX    = S_IRUSR | S_IXUSR;
/* 550 */
static const mode_t PERM_OWNER_GROUP = S_IRUSR | S_IXUSR | S_IRGRP | S_IXGRP;
/* 555 */
static const mode_t PERM_ALL_RX      = S_IRUSR | S_IXUSR | S_IRGRP | S_IXGRP | S_IROTH | S_IXOTH;

TEST(get_permissions, bad) {
    EXPECT_EQ(get_permissions(nullptr, "test", nullptr), -1);
}

TEST(rollup_init, bad) {
    str_t path = REFSTR("test", 4);
    EXPECT_EQ(rollup_init(nullptr, &path), 1);
}

TEST(rollup_child_attach, bad) {
    str_t child_path = REFSTR("test", 4);
    EXPECT_EQ(rollup_child_attach(nullptr, &child_path, SQLITE_OPEN_READONLY), nullptr);
}

TEST(rollup_child_process, bad) {
    rexa_t rexa;
    rexa.parent = (char *) "parent";
    rexa.child = (char *) "child";
    EXPECT_EQ(rollup_child_process(nullptr, nullptr, &rexa), 1);
}

#ifndef __CYGWIN__
TEST(get_isrolledup, bad) {
    EXPECT_EQ(get_isrolledup(nullptr, nullptr), 1);

    sqlite3 *db = nullptr;
    EXPECT_EQ(sqlite3_open(SQLITE_MEMORY, &db), SQLITE_OK);
    ASSERT_NE(db, nullptr);
    EXPECT_EQ(sqlite3_exec(db, "CREATE TABLE " SUMMARY "(canrollup, isrolledup, isroot);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    int isrolledup = -1;

    // bad canrollup
    EXPECT_EQ(sqlite3_exec(db, "INSERT INTO " SUMMARY " VALUES ('-', 1, 1);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    EXPECT_EQ(get_isrolledup(db, &isrolledup), 1);
    EXPECT_EQ(isrolledup, -1);

    EXPECT_EQ(sqlite3_exec(db, "DELETE FROM " SUMMARY ";",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    // bad isrolledup
    EXPECT_EQ(sqlite3_exec(db, "INSERT INTO " SUMMARY " VALUES (1, '-', 1);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sqlite3_close(db);
}

TEST(bottomup_collect_treesummary, nullptr) {
    // fail at top
    EXPECT_EQ(bottomup_collect_treesummary(nullptr, "", nullptr, ISROLLEDUP_KNOWN_YES, nullptr), 1);

    char dirname[] = "XXXXXX";
    ASSERT_EQ(mkdtemp(dirname), dirname);

    sll_t sll;
    sll_init(&sll);
    sll_push_back(&sll, dirname);    // fail to open
    sll_push_back(&sll, (char *) ":memory:");

    EXPECT_EQ(bottomup_collect_treesummary(nullptr, "", &sll, ISROLLEDUP_KNOWN_YES, nullptr), 1);

    sll_destroy(&sll, nullptr);
    EXPECT_EQ(rmdir(dirname), 0);

    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    // break at deleting old treesummary rows becase the table does not exist
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_KNOWN_YES, nullptr), 1);

    // create tables with a bad schemas that will run the delete
    EXPECT_EQ(sqlite3_exec(db, "CREATE TABLE summary (inode, isroot);", nullptr, nullptr, nullptr), SQLITE_OK);
    EXPECT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",     nullptr, nullptr, nullptr), SQLITE_OK);

    // isrolledup=1 fail to insert
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_KNOWN_YES, nullptr), 1);

    // isrolledup=0 fail querytsdb
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_KNOWN_NO, nullptr), 1);

    sqlite3_close(db);
}

TEST(check_pair_permissions, cases) {
    // parent and child are o+rx, same uid/gid
    {
        struct Permissions parent = {PERM_ALL_RX,      1000, 1000};
        struct Permissions child  = {PERM_ALL_RX,      1000, 1000};
        EXPECT_EQ(check_pair_permissions(&parent, &child), (std::size_t) 1);
    }

    // same user/group/other perms, same uid/gid
    {
        struct Permissions parent = {PERM_OWNER_GROUP, 1000, 1000};
        struct Permissions child  = {PERM_OWNER_GROUP, 1000, 1000};
        EXPECT_EQ(check_pair_permissions(&parent, &child), (std::size_t) 1);
    }

    // same user perms, go-rx, same uid (different gid)
    {
        struct Permissions parent = {PERM_OWNER_RX,    1000, 2000};
        struct Permissions child  = {PERM_OWNER_RX,    1000, 3000};
        EXPECT_EQ(check_pair_permissions(&parent, &child), (std::size_t) 1);
    }

    // different uid, no matching condition
    {
        struct Permissions parent = {PERM_OWNER_RX,    1000, 1000};
        struct Permissions child  = {PERM_ALL_RX,      2000, 2000};
        EXPECT_EQ(check_pair_permissions(&parent, &child), (std::size_t) 0);
    }

    // parent o+rx but child not o+rx, different uid
    {
        struct Permissions parent = {PERM_ALL_RX,      1000, 1000};
        struct Permissions child  = {PERM_OWNER_RX,    2000, 2000};
        EXPECT_EQ(check_pair_permissions(&parent, &child), (std::size_t) 0);
    }
}

TEST(bottomup_collect_treesummary, isrolled_up_check_canrollup_zero) {
    // ISROLLEDUP_CHECK with canrollup=0 → isrolledup=0 → collect_not_rolledup_treesummary
    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    // summary table with canrollup, isrolledup, isroot for get_isrolledup
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE summary (canrollup INT, isrolledup INT, isroot INT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "INSERT INTO summary VALUES (0, 0, 1);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    // treesummary table for delete_old_treesummary
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sll_t sll;
    sll_init(&sll);
    int canrollup = 42; // should be reset to 0 by ISROLLEDUP_CHECK path
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_CHECK, &canrollup), 1);
    EXPECT_EQ(canrollup, 0);

    sll_destroy(&sll, nullptr);
    sqlite3_close(db);
}

TEST(bottomup_collect_treesummary, isrolled_up_check_canrollup_one) {
    // ISROLLEDUP_CHECK with canrollup=1, isrolledup=1 → isrolledup=1 → collect_rolledup_treesummary
    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE summary (canrollup INT, isrolledup INT, isroot INT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "INSERT INTO summary VALUES (1, 1, 1);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sll_t sll;
    sll_init(&sll);
    int canrollup = 0;
    // collect_rolledup_treesummary sets *canrollup = 1 (check != ISROLLEDUP_KNOWN_YES)
    // then fails at the rollup compute insert (missing columns in summary)
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_CHECK, &canrollup), 1);
    EXPECT_EQ(canrollup, 1);

    sll_destroy(&sll, nullptr);
    sqlite3_close(db);
}

TEST(bottomup_collect_treesummary, isrolled_up_dont_check) {
    // ISROLLEDUP_DONT_CHECK → skips switch, isrolledup=0 → collect_not_rolledup_treesummary
    // *canrollup is NOT reset by this path
    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    // summary table with mode, uid, gid, isroot for get_permissions
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE summary (mode INT, uid INT, gid INT, isroot INT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "INSERT INTO summary VALUES (0755, 1000, 1000, 1);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sll_t sll;
    sll_init(&sll);
    int canrollup = 99; // should NOT be modified by ISROLLEDUP_DONT_CHECK path
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_DONT_CHECK, &canrollup), 1);
    EXPECT_EQ(canrollup, 99);

    sll_destroy(&sll, nullptr);
    sqlite3_close(db);
}

TEST(bottomup_collect_treesummary, isrolled_up_check_get_isrolledup_fails) {
    // ISROLLEDUP_CHECK where get_isrolledup fails because summary lacks canrollup/isrolledup columns
    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    // summary table missing canrollup and isrolledup columns
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE summary (isroot INT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "INSERT INTO summary VALUES (1);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sll_t sll;
    sll_init(&sll);
    int canrollup = 0;
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_CHECK, &canrollup), 1);

    sll_destroy(&sll, nullptr);
    sqlite3_close(db);
}

TEST(bottomup_collect_treesummary, delete_old_treesummary_fails) {
    // delete_old_treesummary fails because summary lacks isroot column
    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    // summary table missing isroot column
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE summary (canrollup INT, isrolledup INT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sll_t sll;
    sll_init(&sll);
    int canrollup = 0;
    // ISROLLEDUP_KNOWN_YES skips get_isrolledup, goes straight to delete_old_treesummary
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_KNOWN_YES, &canrollup), 1);

    sll_destroy(&sll, nullptr);
    sqlite3_close(db);
}

TEST(bottomup_collect_treesummary, collect_not_rolledup_get_permissions_fails) {
    // collect_not_rolledup_treesummary fails because summary lacks mode/uid/gid columns
    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    // summary table has isroot but missing mode, uid, gid columns
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE summary (isroot INT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "INSERT INTO summary VALUES (1);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sll_t sll;
    sll_init(&sll);
    int canrollup = 0;
    // ISROLLEDUP_KNOWN_NO → isrolledup=0 → collect_not_rolledup_treesummary
    // get_permissions fails because summary lacks mode/uid/gid
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_KNOWN_NO, &canrollup), 1);

    sll_destroy(&sll, nullptr);
    sqlite3_close(db);
}

TEST(bottomup_collect_treesummary, collect_not_rolledup_querytsdb_fails) {
    // collect_not_rolledup_treesummary fails because querytsdb fails (summary lacks required columns)
    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(SQLITE_MEMORY, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr), SQLITE_OK);
    ASSERT_NE(db, nullptr);

    // summary table has isroot, mode, uid, gid but missing columns needed by querytsdb
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE summary (isroot INT, mode INT, uid INT, gid INT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "INSERT INTO summary VALUES (1, 0755, 1000, 1000);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db, "CREATE TABLE treesummary (inode);",
                           nullptr, nullptr, nullptr), SQLITE_OK);

    sll_t sll;
    sll_init(&sll);
    int canrollup = 0;
    // ISROLLEDUP_KNOWN_NO → isrolledup=0 → collect_not_rolledup_treesummary
    // get_permissions succeeds, but querytsdb fails because summary lacks totfiles, etc.
    EXPECT_EQ(bottomup_collect_treesummary(db, "", &sll, ISROLLEDUP_KNOWN_NO, &canrollup), 1);

    sll_destroy(&sll, nullptr);
    sqlite3_close(db);
}

TEST(xattrs_rollup_cleanup, good) {
    // Set up a db.db with XATTRS_ROLLUP and XATTRS_PWD tables so the cleanup
    // callback can delete rollup rows and count remaining pwd entries.
    char dir[] = "XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);

    char dbpath[sizeof(dir) + 1 + DBNAME_LEN];
    snprintf(dbpath, sizeof(dbpath), "%s/%s", dir, DBNAME);

    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(dbpath, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db,
                           "CREATE TABLE " XATTRS_ROLLUP "(filename TEXT); "
                           "CREATE TABLE " XATTRS_PWD "(filename TEXT); "
                           "INSERT INTO " XATTRS_PWD " VALUES ('somefile');",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    EXPECT_EQ(sqlite3_close(db), SQLITE_OK);

    str_t name = REFSTR(dir, strlen(dir));

    // Pass DBNAME as the relative path so fullpath = dir/db.db, matching the
    // file we just created.
    char *relpath = (char *) DBNAME;
    char *data[] = {relpath, nullptr};
    char *columns[] = {nullptr, nullptr};

    EXPECT_EQ(xattrs_rollup_cleanup(&name, 0, data, columns), 0);

    EXPECT_EQ(remove(dbpath), 0);
    EXPECT_EQ(rmdir(dir), 0);
}

TEST(xattrs_rollup_cleanup, file_missing) {
    // A missing xattr db file is not an error during cleanup; the function
    // should return 0 when stat fails with ENOENT.
    char dir[] = "XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);

    str_t name = REFSTR(dir, strlen(dir));

    char *relpath = (char *) "nonexistent";
    char *data[] = {relpath, nullptr};
    char *columns[] = {nullptr, nullptr};

    EXPECT_EQ(xattrs_rollup_cleanup(&name, 0, data, columns), 0);

    EXPECT_EQ(rmdir(dir), 0);
}

TEST(xattrs_rollup_cleanup, opendb_fails) {
    // stat succeeds but opendb fails because the file is not a valid database.
    // The function should return 1 when db is null.
    char dir[] = "XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);

    char filepath[sizeof(dir) + 1 + 16];
    snprintf(filepath, sizeof(filepath), "%s/notadb", dir);
    int fd = open(filepath, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    ASSERT_GE(fd, 0);
    EXPECT_EQ(write(fd, "not a database", 14), 14);
    EXPECT_EQ(close(fd), 0);

    str_t name = REFSTR(dir, strlen(dir));

    char *relpath = (char *) "notadb";
    char *data[] = {relpath, nullptr};
    char *columns[] = {nullptr, nullptr};

    EXPECT_EQ(xattrs_rollup_cleanup(&name, 0, data, columns), 1);

    EXPECT_EQ(remove(filepath), 0);
    EXPECT_EQ(rmdir(dir), 0);
}

TEST(xattrs_rollup_cleanup, sqlite3_exec_fails) {
    // db opens but sqlite3_exec fails because XATTRS_ROLLUP table does not exist.
    // The function should return 1 when the SQL fails.
    char dir[] = "XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);

    char dbpath[sizeof(dir) + 1 + DBNAME_LEN];
    snprintf(dbpath, sizeof(dbpath), "%s/%s", dir, DBNAME);

    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(dbpath, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db,
                           "CREATE TABLE " XATTRS_PWD "(filename TEXT); "
                           "INSERT INTO " XATTRS_PWD " VALUES ('somefile');",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    EXPECT_EQ(sqlite3_close(db), SQLITE_OK);

    str_t name = REFSTR(dir, strlen(dir));

    char *relpath = (char *) DBNAME;
    char *data[] = {relpath, nullptr};
    char *columns[] = {nullptr, nullptr};

    EXPECT_EQ(xattrs_rollup_cleanup(&name, 0, data, columns), 1);

    EXPECT_EQ(remove(dbpath), 0);
    EXPECT_EQ(rmdir(dir), 0);
}

TEST(xattrs_rollup_cleanup, xattr_count_zero_remove_succeeds) {
    // XATTRS_PWD is empty so xattr_count == 0, and remove(fullpath) succeeds.
    // The function should return 0 after removing the empty xattr db file.
    char dir[] = "XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);

    char dbpath[sizeof(dir) + 1 + DBNAME_LEN];
    snprintf(dbpath, sizeof(dbpath), "%s/%s", dir, DBNAME);

    sqlite3 *db = nullptr;
    ASSERT_EQ(sqlite3_open_v2(dbpath, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr), SQLITE_OK);
    ASSERT_EQ(sqlite3_exec(db,
                           "CREATE TABLE " XATTRS_ROLLUP "(filename TEXT); "
                           "CREATE TABLE " XATTRS_PWD "(filename TEXT);",
                           nullptr, nullptr, nullptr), SQLITE_OK);
    EXPECT_EQ(sqlite3_close(db), SQLITE_OK);

    str_t name = REFSTR(dir, strlen(dir));

    char *relpath = (char *) DBNAME;
    char *data[] = {relpath, nullptr};
    char *columns[] = {nullptr, nullptr};

    EXPECT_EQ(xattrs_rollup_cleanup(&name, 0, data, columns), 0);

    // The file should have been removed because xattr_count was 0.
    struct stat st;
    EXPECT_EQ(lstat(dbpath, &st), -1);

    EXPECT_EQ(rmdir(dir), 0);
}

#endif
