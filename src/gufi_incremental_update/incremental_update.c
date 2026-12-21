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



#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <unistd.h>

#include "config.h"
#include "dbutils.h"
#include "debug.h"
#include "rollup.h"

#include "gufi_incremental_update/incremental_update.h"

#define ERRNO_NOT_ERR(free_func, ptr, op, msg, ...)         \
    if (op != 0) {                                          \
        const int err = errno;                              \
        fprintf(stderr, msg ": %s (%d)\n",                  \
                __VA_ARGS__, strerror(err), err);           \
        free_func(ptr);                                     \
        return 0; /* do not stop query from continuing */   \
    }

#define INDEX_ATTACH "indexdb"
#define TREE_ATTACH  "treedb"

#define INDEX "gufi" /* can't use 'index' because that is a keyword */
#define TREE  "tree"

#define UNCHANGED_RENAMED_DELETED "urd"
static const char UNCHANGED_RENAMED_DELETED_CREATE[] =
    DROP_TABLE(UNCHANGED_RENAMED_DELETED)
    "CREATE TABLE " UNCHANGED_RENAMED_DELETED " AS "
    /*
     * keep index data + matching tree data to get
     *     unchanged directories
     *     renamed directories
     *     deleted directories (index, but no tree)
     */
    "SELECT "
    "       " INDEX ".path    AS " INDEX "path, "
    "       " INDEX ".type    AS " INDEX "type, "
    "       " INDEX ".inode   AS " INDEX "inode, "
    "       " INDEX ".pinode  AS " INDEX "pinode, "
    "       " INDEX ".depth   AS " INDEX "depth, "
    "       " INDEX ".suspect AS " INDEX "suspect, "
    "       " TREE  ".path    AS " TREE  "path, "
    "       " TREE  ".type    AS " TREE  "type, "
    "       " TREE  ".inode   AS " TREE  "inode, "
    "       " TREE  ".pinode  AS " TREE  "pinode, "
    "       " TREE  ".depth   AS " TREE  "depth, "
    "       " TREE  ".suspect AS " TREE  "suspect "
    "FROM " INDEX_ATTACH "." SNAPSHOT " AS " INDEX " "
    "LEFT OUTER JOIN " TREE_ATTACH "." SNAPSHOT " AS " TREE " ON " INDEX ".inode == " TREE ".inode "
    ";";

#define CREATED "created"
const char CREATED_CREATE[] =
    DROP_TABLE(CREATED)
    "CREATE TABLE " CREATED " AS "
    /*
     * keep tree data + matching index data to get
     *     create directories (tree, but no index)
     *
     * have to do LEFT JOIN with flipped tables because
     * sqlite3 does not have a RIGHT JOIN
     */
    "SELECT "
    "       " INDEX ".path    AS " INDEX "path, "
    "       " INDEX ".type    AS " INDEX "type, "
    "       " INDEX ".inode   AS " INDEX "inode, "
    "       " INDEX ".pinode  AS " INDEX "pinode, "
    "       " INDEX ".depth   AS " INDEX "depth, "
    "       " INDEX ".suspect AS " INDEX "suspect, "
    "       " TREE  ".path    AS " TREE  "path, "
    "       " TREE  ".type    AS " TREE  "type, "
    "       " TREE  ".inode   AS " TREE  "inode, "
    "       " TREE  ".pinode  AS " TREE  "pinode, "
    "       " TREE  ".depth   AS " TREE  "depth, "
    "       " TREE  ".suspect AS " TREE  "suspect "
    "FROM " TREE_ATTACH "." SNAPSHOT " AS " TREE " "
    "LEFT OUTER JOIN " INDEX_ATTACH "." SNAPSHOT " AS " INDEX " ON " TREE ".inode == " INDEX ".inode "
    "WHERE " INDEX ".inode IS NULL " /* remove all unchanged/renames, leaving only new directories */
    ";";

#define ALL_MATCHES "jt"
static const char ALL_MATCHES_CREATE[] =
    "CREATE TEMPORARY VIEW " ALL_MATCHES " AS "
    "SELECT * FROM " UNCHANGED_RENAMED_DELETED "." UNCHANGED_RENAMED_DELETED " "
    "UNION ALL "
    "SELECT * FROM " CREATED "." CREATED " "
    ";";

#define INCR_DIFF "diff"
static const char INCR_DIFF_CREATE[] =
    DROP_TABLE(INCR_DIFF)
    "CREATE TABLE " INCR_DIFF " AS "
    "SELECT "
    "       * "
    "FROM " ALL_MATCHES " "
    /* only keep changes */
    "WHERE (" INDEX "pinode != " TREE "pinode) " /* new parent directory */
    "  OR  (" INDEX "path   != " TREE "path) "   /* renamed (under same parent) */
    "  OR  (" INDEX "inode IS NULL) "            /* new directory */
    "  OR  (" TREE  "inode IS NULL) "            /* deleted directory */
    "  OR  (" TREE  "suspect == 1) "             /* marked as suspect */
    ";";

/* find directories that were deleted or renamed */
static const char GET_DELETES_AND_MOVE_OUTS[] =
    "SELECT "
    "       " INDEX "path, "
    /* "       " TREE  "path, " */
    "       " TREE  "inode, "
    "       CASE WHEN " TREE "path IS NULL THEN 1 ELSE 0 END "
    "FROM " INCR_DIFF " "
    "WHERE (" TREE  "path IS NULL)"              /* deleted */
    "  OR  (" INDEX "pinode != " TREE "pinode) " /* old path but new directory */
    "  OR  (" INDEX "path   != " TREE "path) "   /* renamed directory */
    "ORDER BY " INDEX "depth DESC "              /* go up tree to avoid deleting moved directories from a parent */
    ";";

/* find directories that were created or renamed */
static const char GET_CREATES_AND_MOVE_INS[] =
    "SELECT "
    /* "       " INDEX "path, " */
    "       " TREE  "path, "
    "       " TREE  "inode, "
    "       CASE WHEN " INDEX "path IS NULL THEN 1 ELSE 0 END "
    "FROM " INCR_DIFF " "
    "WHERE (" INDEX "path IS NULL) "             /* new directory */
    "  OR  (" INDEX "pinode != " TREE "pinode) " /* old path but new directory */
    "  OR  (" INDEX "path   != " TREE "path) "   /* moved directory */
    "ORDER BY " TREE "depth ASC "                /* go down tree to avoid creating new directories under non-existent parents */
    ";";

/* find directories that were changed */
static const char GET_UPDATES[] =
    "SELECT "
    /* "       " INDEX "path, " */
    "       " TREE  "path, "
    /* "       CASE WHEN " INDEX "path == " TREE "path THEN 0 ELSE 1 END, " */
    "       " TREE  "inode "
    /* "       " TREE  "pinode, " */
    /* "       CASE WHEN " INDEX "pinode == " TREE "pinode THEN 0 ELSE 1 END " */
    "FROM " INCR_DIFF " "
    "WHERE " TREE "path IS NOT NULL "            /* exists in source tree */
    "ORDER BY " TREE "depth ASC "                /* not strictly necessasry */
    ";";

/* used by get_urd and get_created */
typedef struct diff_part {
    ino_t inode;
    char *index;            /* reference */
    char *tree;             /* reference */

    char dbname[MAXPATH];   /* filled in */
    int ret;                /* 0 for success; non-0 for error */
} diff_part_t;

static int get_urd(QPTPool_ctx_t *ctx, void *data) {
    diff_part_t *dp = (diff_part_t *) data;
    struct PoolArgs *pa = (struct PoolArgs *) QPTPool_get_args_internal(ctx);

    #define URD_DB_EXT "urd"
    SNPRINTF(dp->dbname, sizeof(dp->dbname),
             "%s/%" STAT_ino "." URD_DB_EXT,
             pa->artifacts.data, dp->inode);

    sqlite3 *db = opendb(dp->dbname, SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE, 0, 0, NULL, NULL);
    if (!db) {
        return (dp->ret = 1);
    }

    fprintf(stdout, "Created artifact %s\n", dp->dbname);

    char *err = NULL;

    /* make snapshots available to this database instance */
    if (!attachdb(dp->index, db, INDEX_ATTACH, SQLITE_OPEN_READONLY, 1, NULL) ||
        !attachdb(dp->tree,  db, TREE_ATTACH,  SQLITE_OPEN_READONLY, 1, NULL)) {
        err = (char *) (uintptr_t) 1; /* set to non-NULL to indicate error */
        goto cleanup;
    }

    /* get directories that were unchanged, renamed, or deleted */
    if (sqlite3_exec(db, UNCHANGED_RENAMED_DELETED_CREATE, NULL, NULL, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not get unchanged/changed/deleted: %s\n", err);
    }

  cleanup:
    closedb(db);

    return (dp->ret = !!err);
}

static int get_created(QPTPool_ctx_t *ctx, void *data) {
    diff_part_t *dp = (diff_part_t *) data;
    struct PoolArgs *pa = (struct PoolArgs *) QPTPool_get_args_internal(ctx);

    #define CREATED_DB_EXT "created"
    SNPRINTF(dp->dbname, sizeof(dp->dbname),
             "%s/%" STAT_ino "." CREATED_DB_EXT,
             pa->artifacts.data, dp->inode);

    sqlite3 *db = opendb(dp->dbname, SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE, 0, 0, NULL, NULL);
    if (!db) {
        return (dp->ret = 1);
    }

    fprintf(stdout, "Created artifact %s\n", dp->dbname);

    char *err = NULL;

    /* make snapshots available to this database instance */
    if (!attachdb(dp->index, db, INDEX_ATTACH, SQLITE_OPEN_READONLY, 1, NULL) ||
        !attachdb(dp->tree,  db, TREE_ATTACH,  SQLITE_OPEN_READONLY, 1, NULL)) {
        err = (char *) (uintptr_t) 1; /* set to non-NULL to indicate error */
        goto cleanup;
    }

    /* get directories that were created */
    if (sqlite3_exec(db, CREATED_CREATE, NULL, NULL, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not get created: %s\n", err);
    }

  cleanup:
    closedb(db);

    return (dp->ret = !!err);
}

void *wrap_work(struct work *work, void *ptr) {
    struct GenSnapshot *src = (struct GenSnapshot *) ptr;

    struct GenSnapshot *out = malloc(sizeof(*out));
    *out = *src;
    out->work = work;
    out->free_work = free;

    /*
     * have to add directory count first to prevent children from
     * subtracting from counter early and allowing wait loop to
     * break out early
     */
    pthread_mutex_lock(out->mutex);
    ++(*out->counter);
    pthread_cond_broadcast(out->cond);
    pthread_mutex_unlock(out->mutex);

    return out;
}

void delete_artifact(const char *path) {
    if (path) {
        if (remove(path) == 0) {
            fprintf(stdout, "Deleted artifact %s\n", path);
        }
        else {
            const int err = errno;
            fprintf(stderr, "Error: Could not remove %s: %s (%d)\n",
                    path, strerror(err), err);
        }
    }
}

/* create db file containing the differences between the index and current state of the tree */
#define DIFF_SNAPSHOT_EXT "diff"
static int get_diff(struct PoolArgs *pa, const ino_t inode, struct GenSnapshot *index, struct GenSnapshot *tree, const str_t *diff) {
    diff_part_t urd = {
        .inode  = inode,
        .index  = index->snapshot.data,
        .tree   = tree->snapshot.data,
        .dbname = "",
        .ret    = 1, /* default to error */
    };

    diff_part_t created = {
        .inode  = inode,
        .index  = index->snapshot.data,
        .tree   = tree->snapshot.data,
        .dbname = "",
        .ret    = 1, /* default to error */
    };

    /* get matches in parallel */
    QPTPool_wait(pa->ctx);
    QPTPool_enqueue(pa->ctx, get_urd,     &urd);
    QPTPool_enqueue(pa->ctx, get_created, &created);
    QPTPool_wait(pa->ctx);

    /* should probably check return values */

    sqlite3 *db = opendb(diff->data, SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE, 0, 0, NULL, NULL);
    if (!db) {
        return 1;
    }

    fprintf(stdout, "Created artifact %s\n", diff->data);

    char *err = NULL;

    /* make pieces of partial changes available to this database instance */
    if (!attachdb(urd.dbname,     db, UNCHANGED_RENAMED_DELETED, SQLITE_OPEN_READONLY, 1, NULL) ||
        !attachdb(created.dbname, db, CREATED,                   SQLITE_OPEN_READONLY, 1, NULL)) {
        err = (char *) (uintptr_t) 1; /* set to non-NULL to indicate error */
        goto cleanup;
    }

    /* create a view of all changes between the index and the tree */
    if (sqlite3_exec(db, ALL_MATCHES_CREATE, NULL, NULL, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not create all matches view: %s\n", err);
        goto cleanup;
    }

    /* write reduced diff to db file */
    if (sqlite3_exec(db, INCR_DIFF_CREATE, NULL, NULL, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not create diff table: %s\n", err);
    }

  cleanup:
    closedb(db);

    if (!pa->in.artifacts.keep) {
        delete_artifact(created.dbname);
        delete_artifact(urd.dbname);
    }

    return !!err;
}

static int apply_removes_and_move_outs_callback(void *args, int count, char **data, char **columns) {
    (void) count; (void) columns;

    struct GenSnapshot *index = (struct GenSnapshot *) args;
    struct PoolArgs *pa = index->pa;

    /* const char *indexpath = data[0]; */
    /* const char *treepath  = data[1]; */
    /* const char *treeinode = data[2]; */
    /* const char  del       = data[3][0]; */

    const char *indexpath = data[0];
    const char *treeinode = data[1];
    const char  del       = data[2][0];

    char path[MAXPATH];
    const size_t path_len = SNFORMAT_S(path, sizeof(path), 2,
                                       index->work->name, index->parent_len, /* parent comes with trailing slash */
                                       indexpath, strlen(indexpath));

    /* delete index directory */
    if (del == '1') {
        char dbname[MAXPATH];
        SNFORMAT_S(dbname, sizeof(dbname), 3,
                   path, path_len,
                   "/", (size_t) 1,
                   DBNAME, DBNAME_LEN);

        ERRNO_NOT_ERR(free, NULL,
                      unlink(dbname), "    Error: Could not delete " DBNAME " in \"%s\"",
                      path);
        ERRNO_NOT_ERR(free, NULL,
                      rmdir(path),    "    Error: Could not rmdir \"%s\"",
                      path);

        fprintf(stdout, "    Deleted directory \"%s\"\n", path);
    }
    /* move index directory into parking lot */
    else {
        char plname[MAXPATH];
        SNFORMAT_S(plname, sizeof(plname), 4,
                   pa->parking_lot.data, pa->parking_lot.len,
                   "/",  (size_t) 1,
                   "d.", (size_t) 2,
                   treeinode, strlen(treeinode));

        ERRNO_NOT_ERR(free, NULL,
                      rename(path, plname), "    Error: Could not move \"%s\" to parking lot \"%s\"",
                      path, plname);

        fprintf(stdout, "    Moved directory \"%s\" into parking lot \"%s\"\n", path, plname);
    }

    return 0;
}

static int apply_removes_and_move_outs(sqlite3 *db, struct GenSnapshot *index) {
    fprintf(stdout, "Start deleting directories and moving directories to the parking lot\n");

    struct start_end timer;
    clock_gettime(CLOCK_MONOTONIC, &timer.start);

    char *err = NULL;
    if (sqlite3_exec(db, GET_DELETES_AND_MOVE_OUTS,
                     apply_removes_and_move_outs_callback,
                     index, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not get removes and move outs from diff table: %s\n", err);
        return 1;
    }

    clock_gettime(CLOCK_MONOTONIC, &timer.end);
    const long double processtime = sec(nsec(&timer));

    fprintf(stdout, "Time spent deleting directories and moving directories to the parking lot: %.2Lfs\n", processtime);

    return 0;
}

static int apply_creates_and_move_ins_callback(void *args, int count, char **data, char **columns) {
    (void) count; (void) columns;

    struct GenSnapshot *index = (struct GenSnapshot *) args;
    struct PoolArgs *pa = index->pa;

    /* const char *indexpath = data[0]; */
    /* const char *treepath  = data[1]; */
    /* const char *treeinode = data[2]; */
    /* const char  new       = data[3][0]; */

    const char *treepath  = data[0]; /* if the directory is new, the indexpath is NULL, so generate the indexpath */
    const char *treeinode = data[1];
    const char  new       = data[2][0];

    char path[MAXPATH];
    SNFORMAT_S(path, sizeof(path), 2,
               index->work->name, index->parent_len, /* parent comes with trailing slash */
               treepath, strlen(treepath));

    /* create index directory */
    if (new == '1') {
        ERRNO_NOT_ERR(free, NULL,
                      mkdir(path, 0775), "    Error: Could not mkdir \"%s\"",
                      path);

        /* db.db is not created here */

        fprintf(stdout, "    Created directory \"%s\"\n", path);
    }
    /* move index directory from parking lot */
    else {
        char plname[MAXPATH];
        SNFORMAT_S(plname, sizeof(plname), 4,
                   pa->parking_lot.data, pa->parking_lot.len,
                   "/",  (size_t) 1,
                   "d.", (size_t) 2,
                   treeinode, strlen(treeinode));

        ERRNO_NOT_ERR(free, NULL,
                      rename(plname, path), "    Error: Could not move from parking lot \"%s\" to \"%s\"",
                      plname, path);

        fprintf(stdout, "    Moved directory \"%s\" from parking lot to \"%s\"\n", plname, path);
    }

    return 0;
}

static int apply_creates_and_move_ins(sqlite3 *db, struct GenSnapshot *index) {
    fprintf(stdout, "Start creating directories and moving directories back from the parking lot\n");

    struct start_end timer;
    clock_gettime(CLOCK_MONOTONIC, &timer.start);

    char *err = NULL;
    if (sqlite3_exec(db, GET_CREATES_AND_MOVE_INS,
                     apply_creates_and_move_ins_callback,
                     index, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not get creates and move ins from diff table: %s\n", err);
        return 1;
    }

    clock_gettime(CLOCK_MONOTONIC, &timer.end);
    const long double processtime = sec(nsec(&timer));

    fprintf(stdout, "Time spent creating directories and moving directories back from the parking lot: %.2Lfs\n", processtime);

    return 0;
}

struct UpdateDir {
    str_t treepath;
    str_t treeinode;
    struct GenSnapshot *index;
};

static void free_ud(struct UpdateDir *ud) {
    str_free_existing(&ud->treeinode);
    str_free_existing(&ud->treepath);
    free(ud);
}

/* update a single directory by moving the <parking lot>/<dir inode> database file into the correct path */
static int apply_update(QPTPool_ctx_t *ctx, void *data) {
    struct PoolArgs *pa = (struct PoolArgs *) QPTPool_get_args_internal(ctx);
    struct UpdateDir *ud = (struct UpdateDir *) data;

    char path[MAXPATH];
    const size_t path_len = SNFORMAT_S(path, sizeof(path), 2,
                                       ud->index->work->name, ud->index->parent_len, /* parent comes with trailing slash */
                                       ud->treepath.data, ud->treepath.len);

    /* move database file from parking lot */
    char plname[MAXPATH];
    SNFORMAT_S(plname, sizeof(plname), 3,
               pa->parking_lot.data, pa->parking_lot.len,
               "/", (size_t) 1,
               ud->treeinode.data, ud->treeinode.len);

    struct stat st;
    if (stat(plname, &st) != 0) {
        const int err = errno;
        if (err == ENOENT) {
            /*
             * Moving between subtrees results in the move being split
             * into a delete and a create dir (without a corresponding
             * db file since the other side deleted the directory and
             * the db file instead of moving them into the parking
             * lot). This means that the entire subtree that was moved
             * must be reindexed.
             *
             * TODO: Figure out how to detect moves
             *     - without JOIN-ing the entire tree with the entire index
             *     - without adding ordering requirements
             * Not sure this is possible.
             *
             * A non-code solution is to just wait for the next index
             * update. If a new index is created, the data for those
             * directories will be generated. If the index is
             * incrementally updated, the missing db files will be
             * detected, generated, and moved in. This has the issue
             * that the updated index has actual errors (missing db
             * files) instead of simply missing data due to not
             * guaranteeing a specific state.
             *
             * If using suspect lists, another category can be added
             * to indicate that a delete is actually the first half of
             * a move, and move the directory into the parking lot
             * instead of actually deleting it. Not sure how to handle
             * with suspect time.
             */

            /*
             * treepath is relative to the source parent; use its canonical
             * parent so lstat and opendir do not depend on the cwd.
             */
            char *source_path = NULL;
            const size_t source_path_len = SNFORMAT_S_ALLOC(&source_path, 2,
                                                            pa->source_parent.data, pa->source_parent.len,
                                                            ud->treepath.data, ud->treepath.len);
            struct work *work = new_work_with_name(NULL, 0, source_path, source_path_len);
            work->basename_len = source_path_len - dirname_len(source_path, source_path_len);

            /* inode is already known, but need to lstat for remaining values */
            if (lstat_wrapper(work->name, &work->statuso, &work->crtime,
                              &work->stat_called, 1, NULL) == 0) {
                DIR *dir = opendir_wrapper(work->name, O_NOFOLLOW, NULL);
                if (dir) {
                    struct entry_data ed = {0};
                    ed.type = 'd';
                    const int rc = reindex_dir(ctx, work, &ed, dir);
                    closedir(dir);
                    free(work);
                    free(source_path);

                    if (rc < 0) {
                        free_ud(ud);
                        return 0; /* always return ok */
                    }

                    goto move_update_db;
                }
            }

            free(work);
            free(source_path);
        }
        else {
            /* some other error */
            fprintf(stderr, "    Warning: Could not stat update " DBNAME " in parking lot \"%s\": %s (%d)\n",
                    plname, strerror(err), err);
        }

        free_ud(ud);

        /* always return ok */
        return 0;
    }

  move_update_db:
    ;

    /* move db in parking lot to the new path in the updated index */

    /* destination of the database file */
    char dbname[MAXPATH];
    SNFORMAT_S(dbname, sizeof(dbname), 3,
               path, path_len,
               "/", (size_t) 1,
               DBNAME, DBNAME_LEN);

    ERRNO_NOT_ERR(free_ud, ud,
                  rename(plname, dbname), "    Error: Could not move updated db.db from parking lot \"%s\" to \"%s\"\n",
                  plname, path);

    fprintf(stdout, "    Update db \"%s\" moved to \"%s\"\n",
            plname, dbname);

    /* open the updated db */
    sqlite3 *db = opendb(dbname, SQLITE_OPEN_READONLY, 0, 0, NULL, NULL);
    if (!db) {
        free(ud);
        return 0; /* do not stop query from continuing */
    }

    struct Permissions perms = {0};
    char *err = NULL;
    if (sqlite3_exec(db, "SELECT mode, uid, gid FROM " SUMMARY ";",
                     get_permissions_callback, &perms, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not get permissions from \"%s\": %s\n", dbname, err);
        closedb(db);
        free(ud);
        return 0; /* do not stop query from continuing */
    }

    closedb(db);

    ERRNO_NOT_ERR(free_ud, ud,
                  chmod(path, perms.mode & (S_IRWXU | S_IRWXG | S_IRWXO)),
                  "    Error: Could not change permission of directory \"%s\" to %3o",
                  path, perms.mode & (S_IRWXU | S_IRWXG | S_IRWXO));

    ERRNO_NOT_ERR(free_ud, ud,
                  chown(path, perms.uid, perms.gid),
                  "    Error: Could not change owners of directory \"%s\" to %" STAT_uid ":%" STAT_gid "\n",
                  path, perms.uid, perms.gid);

    ERRNO_NOT_ERR(free_ud, ud,
                  chmod(dbname, perms.mode & (S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH)),
                  "    Error: Could not change permission of database \"%s\" to %3o",
                  dbname, perms.mode & (S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH));

    ERRNO_NOT_ERR(free_ud, ud,
                  chown(dbname, perms.uid, perms.gid),
                  "    Error: Could not change owners of directory \"%s\" to %" STAT_uid ":%" STAT_gid "\n",
                  path, perms.uid, perms.gid);

    fprintf(stdout, "    Updated permissions of \"%s\"\n", path);

    free_ud(ud);

    return 0;
}

static int apply_updates_callback(void *args, int count, char **data, char **columns) {
    (void) count; (void) columns;

    struct GenSnapshot *index = (struct GenSnapshot *) args;
    struct PoolArgs *pa = index->pa;

    /* const char *indexpath  = data[0]; */
    /* const char *treepath   = data[1]; */
    /* const char renamed     = data[2][0]; */
    /* const char *treeinode  = data[3]; */
    /* const char *treepinode = data[4]; */
    /* const char  moved      = data[5][0]; */

    const char *treepath   = data[0];
    const char *treeinode  = data[1];

    struct UpdateDir *ud = calloc(1, sizeof(*ud));

    str_alloc_existing(&ud->treepath, strlen(treepath));
    memcpy(ud->treepath.data, treepath, ud->treepath.len);

    str_alloc_existing(&ud->treeinode, strlen(treeinode));
    memcpy(ud->treeinode.data, treeinode, ud->treeinode.len);

    ud->index = index;

    QPTPool_enqueue(pa->ctx, apply_update, ud);

    return 0;
}

static int apply_updates(struct PoolArgs *pa, sqlite3 *db, struct GenSnapshot *index) {
    fprintf(stdout, "Start updating databases and directories\n");

    char *err = NULL;
    if (sqlite3_exec(db, GET_UPDATES,
                     apply_updates_callback,
                     index, &err) != SQLITE_OK) {
        sqlite_print_err_and_free(err, stderr, "Could not get updates from diff table: %s\n", err);
        return 1;
    }

    QPTPool_wait(pa->ctx);

    return 0;
}

int incremental_update(struct PoolArgs *pa, const ino_t inode, struct GenSnapshot *index, struct GenSnapshot *tree) {
    /* generate the name of the diff database (<subtree root inode>.diff) */
    const size_t diff_name_len = pa->artifacts.len + 1 + UINT64_DIGITS + 1 + sizeof(DIFF_SNAPSHOT_EXT) - 1;
    str_t diff;
    str_alloc_existing(&diff, diff_name_len);
    SNPRINTF(diff.data, diff.len + 1,
             "%s/%" STAT_ino "." DIFF_SNAPSHOT_EXT,
             pa->artifacts.data, inode);

    /* generate the diff database */
    if (get_diff(pa, inode, index, tree, &diff) != 0) {
        str_free_existing(&diff);
        return 1;
    }

    /* reopen diff database in read-only mode */
    sqlite3 *db = opendb(diff.data, SQLITE_OPEN_READONLY, 0, 0, NULL, NULL);
    if (!db) {
        str_free_existing(&diff);
        return 1;
    }

    index->pa = pa;

    /* apply changes */
    const int ret = !(
        (apply_removes_and_move_outs(db, index) == 0) &&
        (apply_creates_and_move_ins(db, index) == 0) &&
        (apply_updates(pa, db, index) == 0)
    );

    closedb(db);

    if (!pa->in.artifacts.keep) {
        delete_artifact(diff.data);
    }
    str_free_existing(&diff);

    return ret;
}
