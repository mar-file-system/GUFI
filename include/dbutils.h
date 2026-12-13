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



#ifndef DBUTILS_H
#define DBUTILS_H

#include <stdint.h>
#include <sys/stat.h>
#include <sys/types.h>

#include <sqlite3.h>

#include "SinglyLinkedList.h"
#include "addqueryfuncs.h"
#include "template_db.h"
#include "utils.h"
#include "xattrs.h"

#ifdef __cplusplus
extern "C" {
#endif

#define SQLITE_MEMORY ":memory:"

#if defined(__APPLE__) || defined(__linux__)
#define GUFI_SQLITE_VFS       "unix-none"
#elif defined(__CYGWIN__)
#define GUFI_SQLITE_VFS       "win32-none"
#endif
#define GUFI_SQLITE_VFS_URI   "&vfs=" GUFI_SQLITE_VFS

#define DROP_TABLE(name) "DROP TABLE IF EXISTS " name ";"
#define DROP_VIEW(name)  "DROP VIEW  IF EXISTS " name ";"

/* contains all file and link metadata for the current directory */
/* prefer pentries over entries */
#define ENTRIES           "entries"
#define ENTRIES_SCHEMA(name, extra_cols)                                     \
    "CREATE TABLE " name "(" extra_cols                                      \
    /* st_ino identifies an entry only within one filesystem, so an index    \
       that spans more than one needs st_dev alongside it. dev precedes      \
       inode to match the order of struct stat.                              \
                                                                             \
       PENTRIES_ROLLUP_SCHEMA must keep dev in the same ordinal position:    \
       the pentries view UNIONs the two, and SQLite requires equal arity     \
       and matching order. gufi_vt declares its own copy of this list. */    \
    "name TEXT, type TEXT, dev INT64, inode TEXT, mode INT64, nlink INT64, " \
    "uid INT64, gid INT64, size INT64, blksize INT64, blocks INT64, "        \
    "atime INT64, mtime INT64, ctime INT64, "                                \
    "linkname TEXT, xattr_names BLOB, crtime INT64, "                        \
    "ossint1 INT64, ossint2 INT64, ossint3 INT64, ossint4 INT64, "           \
    "osstext1 TEXT, osstext2 TEXT"                                           \
    ");"
extern const char ENTRIES_CREATE[];
extern const char ENTRIES_INSERT[];

/* directory metadata + aggregate data */
#define SUMMARY           "summary"
#define SUMMARY_SCHEMA(name, extra_cols)                                     \
    "CREATE TABLE " name "(" extra_cols                                      \
    "name TEXT, type TEXT, dev INT64, inode TEXT, mode INT64, nlink INT64, " \
    "uid INT64, gid INT64, size INT64, blksize INT64, blocks INT64, "        \
    "atime INT64, mtime INT64, ctime INT64, "                                \
    "linkname TEXT, xattr_names BLOB, crtime INT64, "                        \
    "totfiles INT64, totlinks INT64, "                                       \
    "minuid INT64, maxuid INT64, mingid INT64, maxgid INT64, "               \
    "minsize INT64, maxsize INT64, totzero INT64, "                          \
    "totltk INT64, totmtk INT64, "                                           \
    "totltm INT64, totmtm INT64, "                                           \
    "totmtg INT64, totmtt INT64, "                                           \
    "totsize INT64, "                                                        \
    "minctime INT64, maxctime INT64, totctime INT64, "                       \
    "minmtime INT64, maxmtime INT64, totmtime INT64, "                       \
    "minatime INT64, maxatime INT64, totatime INT64, "                       \
    "minblocks INT64, maxblocks INT64, totblocks INT16, "                    \
    "totxattr INT64, depth INT64, "                                          \
    "mincrtime INT64, maxcrtime INT64, totcrtime INT64, "                    \
    "minossint1 INT64, maxossint1 INT64, totossint1 INT64, "                 \
    "minossint2 INT64, maxossint2 INT64, totossint2 INT64, "                 \
    "minossint3 INT64, maxossint3 INT64, totossint3 INT64, "                 \
    "minossint4 INT64, maxossint4 INT64, totossint4 INT64, "                 \
    "rectype INT64, pinode TEXT, isroot INT64, "                             \
    "canrollup INT64, isrolledup INT64"                                      \
    ");"
extern const char SUMMARY_CREATE[];

/* view of summary table with rollups */
#define VRSUMMARY         "vrsummary"
extern const char VRSUMMARY_CREATE[];

/* pentries pulled from children */
#define PENTRIES_ROLLUP   "pentries_rollup"
#define PENTRIES_ROLLUP_SCHEMA(name)                                         \
    "CREATE TABLE " name "("                                                 \
    /* dev/inode order must match ENTRIES_SCHEMA -- see the note there */    \
    "name TEXT, type TEXT, dev INT64, inode TEXT, mode INT64, nlink INT64, " \
    "uid INT64, gid INT64, size INT64, blksize INT64, blocks INT64, "        \
    "atime INT64, mtime INT64, ctime INT64, "                                \
    "linkname TEXT, xattr_names BLOB, crtime INT64, "                        \
    "ossint1 INT64, ossint2 INT64, ossint3 INT64, ossint4 INT64, "           \
    "osstext1 TEXT, osstext2 TEXT, "                                         \
    "pinode TEXT, ppinode TEXT"                                              \
    ");"
extern const char PENTRIES_ROLLUP_CREATE[];
extern const char PENTRIES_ROLLUP_INSERT[];

/* (entries + summary.inode) UNION pentries_rollup */
#define PENTRIES          "pentries"
extern const char PENTRIES_CREATE[];

/* vrentries is not created because rolled up entries tables are not correct */

/* view of pentries view with rollups */
#define VRPENTRIES        "vrpentries"
extern const char VRPENTRIES_CREATE[];

/* aggregate data of tree starting at current directory */
#define TREESUMMARY       "treesummary"
#define TREESUMMARY_SCHEMA(name, extra_cols)                                              \
    "CREATE TABLE IF NOT EXISTS " name "(" extra_cols                                     \
    "inode TEXT, pinode TEXT, "                                                           \
    "totsubdirs INT64, "                                                                  \
    "maxsubdirfiles INT64, maxsubdirlinks INT64, maxsubdirsize INT64, "                   \
    "totfiles INT64, totlinks INT64, "                                                    \
    "minuid INT64, maxuid INT64, mingid INT64, maxgid INT64, "                            \
    "minsize INT64, maxsize INT64, totzero INT64, "                                       \
    "totltk INT64, totmtk INT64, "                                                        \
    "totltm INT64, totmtm INT64, "                                                        \
    "totmtg INT64, totmtt INT64, "                                                        \
    "totsize INT64, "                                                                     \
    "minctime INT64, maxctime INT64, totctime INT64, "                                    \
    "minmtime INT64, maxmtime INT64, totmtime INT64, "                                    \
    "minatime INT64, maxatime INT64, totatime INT64, "                                    \
    "minblocks INT64, maxblocks INT64, totblocks INT64, "                                 \
    "totxattr INT64, depth INT64, "                                                       \
    "mincrtime INT64, maxcrtime INT64, totcrtime INT64, "                                 \
    "minossint1 INT64, maxossint1 INT64, totossint1 INT64, "                              \
    "minossint2 INT64, maxossint2 INT64, totossint2 INT64, "                              \
    "minossint3 INT64, maxossint3 INT64, totossint3 INT64, "                              \
    "minossint4 INT64, maxossint4 INT64, totossint4 INT64, "                              \
    "totextdbs INT64, rectype INT64, uid INT64, gid INT64"                                \
    "); "
#define TREESUMMARY_CREATE                                                                \
    DROP_TABLE(TREESUMMARY)                                                               \
    TREESUMMARY_SCHEMA(TREESUMMARY, "")

extern const char TREESUMMARY_EXISTS[];

extern const char vssqldir[];
extern const char vssqluser[];
extern const char vssqlgroup[];

extern const char vtssqldir[];
extern const char vtssqluser[];
extern const char vtssqlgroup[];

/* summary table + extra joins on inode */
#define SUMMARYLONG       "summarylong"
extern const char SUMMARYLONG_CREATE[];

/* vrsummary view + extra joins on inode */
#define VRSUMMARYLONG     "vrsummarylong"
extern const char VRSUMMARYLONG_CREATE[];

/* views to join external databases to */
#define ESUMMARY          "e" SUMMARY
#define EPENTRIES         "e" PENTRIES
#define EXSUMMARY         "e" XSUMMARY
#define EXPENTRIES        "e" XPENTRIES
#define EVRSUMMARY        "e" VRSUMMARY
#define EVRPENTRIES       "e" VRPENTRIES
#define EVRXSUMMARY       "e" VRXSUMMARY
#define EVRXPENTRIES      "e" VRXPENTRIES

/* name doesn't matter, so long as it is not used by callers */
#define ATTACH_NAME "tree"
sqlite3 *attachdb_raw   (const char *name, sqlite3 *db, const char *dbn,
                         const int print_err, const uint64_t *no_print_errno);
sqlite3 *attachdb       (const char *name, sqlite3 *db, const char *dbn, const int flags,
                         const int print_err, const uint64_t *no_print_errno);
sqlite3 *detachdb_cached(const char *name, sqlite3 *db, const char *sql,
                         const int print_err, const uint64_t *no_print_errno);
sqlite3 *detachdb       (const char *name, sqlite3 *db, const char *dbn,
                         const int print_err, const uint64_t *no_print_errno);

int create_table_wrapper(const char *name, sqlite3 *db, const char *sql_name, const char *sql);
int create_treesummary_tables(const char *name, sqlite3 *db, void *args);

int set_db_pragmas(sqlite3 *db);

typedef int (*modifydb_func)(const char *name, sqlite3 *db, void *args);

sqlite3 *opendb(const char *name, int flags, const int setpragmas, const int load_extensions,
                modifydb_func modifydb, void *modifydb_args);

int querytsdb(const char *name, struct sum *sum, sqlite3 *db, int ts);

int startdb(sqlite3 *db);

int stopdb(sqlite3 *db);

void closedb(sqlite3 *db);

int copy_columns_callback(void *args, int count, char **data, char **columns);

void insertdbfin(sqlite3_stmt *res);

sqlite3_stmt *insertdbprep(sqlite3 *db, const char *sqli);

/*
 * Prepare a statement for execution with bound parameters.
 * Returns NULL on failure.
 */
sqlite3_stmt *dbprep(sqlite3 *db, const char *sql);

/*
 * Run a prepared statement to completion. Returns 0 on success.
 * The bound parameters are left in place; use dbreset() to clear them.
 */
int dbstep(sqlite3_stmt *res);

/*
 * Clear the bound parameters of a prepared statement and reset it so that it
 * can be executed again.
 */
void dbreset(sqlite3_stmt *res);

/* Finalize a prepared statement. */
void dbclose(sqlite3_stmt *res);

/* insert entries and xattr names */
int insertdbgo(struct work *pwork, struct entry_data *data, sqlite3_stmt *res);
/* insert directly into xattrs_avail in the associated db */
int insertdbgo_xattrs_avail(struct work *pwork, struct entry_data *data, sqlite3_stmt *res);
/* figure out where the xattr should go and insert it there */
int insertdbgo_xattrs(struct input *in, struct stat *dir,
                      struct work *pwork, struct entry_data *data,
                      sll_t *xattr_db_list, struct template_db *xattr_template,
                      const char *topath, const size_t topath_len,
                      sqlite3_stmt *xattrs_res, sqlite3_stmt *xattr_files_res);

int insertsumdb(sqlite3 *sdb, const char *path, struct work *pwork, struct entry_data *data, struct sum *su);

int inserttreesumdb(const char *name, sqlite3 *sdb, struct sum *su, int rectype, int uid, int gid);

/* insert a summary row for the index parent directory so treesummary works at that level */
int insert_index_parent_summary(const str_t *index_parent);

/* xattr db list item */
struct xattr_db {
    long long int pinode;

    char filename[MAXPATH];
    size_t filename_len;

    /* db.db, per-user, or per-group db */
    sqlite3 *db;
    sqlite3_stmt *res;

    /* db.db */
    sqlite3_stmt *file_list;

    struct stat st;
};

struct xattr_db *create_xattr_db(struct template_db *tdb,
                                 const char *path, const size_t path_len,
                                 struct input *in,
                                 long long int pinode,
                                 uid_t uid, gid_t gid, mode_t mode,
                                 sqlite3_stmt *file_list);
void destroy_xattr_db(void *ptr);

void setup_xattrs_views(struct input *in, sqlite3 *db,
                        struct work *work, size_t *extdb_count);

/* convert characters in sqlite URI paths */
size_t sqlite_uri_path(char *dst, size_t dst_size,
                       const char *src, size_t *src_len);

void sqlite_print_err_and_free(char *err, FILE *stream, const char *format, ...);

int treesummary_exists_callback(void *args, int count, char **data, char **columns);

/* caller frees types */
int get_col_types(sqlite3 *db, const str_t *sql, int **types, int *cols);
/* caller frees names, names[i], and lens */
int get_col_names(sqlite3 *db, const str_t *sql, char ***names, size_t **lens, int *cols);

/* Finish setting up a temp in-memory database for column discovery. */
int setup_discovery_db(sqlite3 *db, struct input *in);

/*
 * validate a str_t is a safe SQL identifier
 * returns 1 if safe, 0 otherwise
 */
int is_safe_identifier(const str_t *s);

/* ******************************************************************* */
/* virtual table signatures (since they don't have associated headers) */

int sqlite3_gufivt_init(
    sqlite3 *db,
    char **pzErrMsg,
    const sqlite3_api_routines *pApi);

int sqlite3_runvt_init(
    sqlite3 *db,
    char **pzErrMsg,
    const sqlite3_api_routines *pApi);

/* ******************************************************************* */

#ifdef __cplusplus
}
#endif

#endif
