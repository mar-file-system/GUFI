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
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <sqlite3ext.h>
SQLITE_EXTENSION_INIT1

#include "pcre.h"

#include "SinglyLinkedList.h"
#include "addqueryfuncs.h"
#include "bf.h"
#include "dbutils.h"
#include "extensions.h"
#include "external_attach.h"
#include "external_copy.h"
#include "internal_copy.h"
#include "popen_argv.h"
#include "print.h"
#include "utils.h"

#include "gufi_query/PoolArgs.h"

/* local reference of SQLite 3 API struct for passing to extensions */
const sqlite3_api_routines *SQLITE_API_ROUTINES = NULL;

/*
 * GUFI Virtual Tables Module
 *
 * This file contains GUFI virtual tables in the form of
 * gufi_vt_* and gufi_vt.
 *
 * gufi_vt_* is a set of virtual tables with fixed schemas that can be
 * queried directly for ease of use:
 *
 *     SELECT * FROM gufi_vt_pentries('index'[, ...]);
 *
 * gufi_vt is a true virtual table as described by the SQLite Virtual
 * Table documentation (https://www.sqlite.org/vtab.html). It is
 * intended for power users that have some understanding of how
 * gufi_query works and the idiosyncrasies of the gufi_vt module:
 *
 *     CREATE VIRTUAL TABLE temp.gufi
 *     USING gufi_vt(threads=2, E="SELECT * FROM pentries", index=path);
 *
 *     SELECT * FROM gufi;
 *
 * See the respective comments below for details.
 */

static const char *GUFI_QUERY = "gufi_query";

typedef struct gufi_query_cmd {
    str_t remote_cmd;         /* command to send this run to a remote host (i.e. ssh); prefixes gufi_query command */
    sll_t remote_args;        /* list of str_t that are single arguments to remote_cmd (i.e. user@remote) */
    int verbose;              /* print gufi_query command */

    str_t gufi_query;         /* command to run; defaults to gufi_query */
    str_t threads;            /* number of threads in string form to avoid converting back and forth */
    str_t a;                  /* gufi_query -a <0|1|2> */
    str_t min_level;          /* defaults to 0; set to non-0 if index root should be used with path list */
    str_t max_level;          /* defaults to (uint64_t) -1 */
    str_t dir_match_uid;
    int dir_match_uid_set;
    str_t dir_match_gid;
    int dir_match_gid_set;
    struct {
        str_t create;
        str_t insert;
    } global_db;

    /* sql */

    /*
     * SQL to set up temporary single table that does not exist in
     * default GUFI to allow for result column types to be discovered
     */
    str_t setup_res_col_type;

    str_t I;
    str_t T;
    str_t S;
    str_t E;
    str_t K;
    str_t J;
    str_t G;
    str_t F;

    str_t path_list;          /* list of paths to process; if min-level is 0, these should be full paths/relative to pwd */
    str_t p;                  /* source path */
    sll_t plugins;            /* gufi_query plugin library paths */
    sll_t no_print_errno;     /* errno numbers stored as strings */

    sll_t external_attach;    /* list of external attach database args */
    sll_t external_copy;      /* list of external copy database args */
    sll_t internal_copy;      /* list of internal copy database args */

    sll_t indexroots;         /* list of index roots to pass to gufi_query */
} gq_cmd_t;

static void gq_cmd_init(gq_cmd_t *cmd) {
    memset(cmd, 0, sizeof(*cmd));
    sll_init(&cmd->remote_args);
    cmd->gufi_query.data = (char *) GUFI_QUERY;
    sll_init(&cmd->plugins);
    sll_init(&cmd->no_print_errno);
    sll_init(&cmd->indexroots);
    sll_init(&cmd->external_attach);
    sll_init(&cmd->external_copy);
    sll_init(&cmd->internal_copy);
}

static void gq_cmd_destroy(gq_cmd_t *cmd) {
    sll_destroy(&cmd->internal_copy, free);        /* list of allocated ics_t */
    sll_destroy(&cmd->external_copy, ecs_free);    /* list of allocated ecs_t */
    sll_destroy(&cmd->external_attach, free);      /* list of allocated eas_t */
    sll_destroy(&cmd->indexroots, NULL);           /* list of references to argv[i] */
    sll_destroy(&cmd->no_print_errno, NULL);       /* list of references to argv[i] */
    sll_destroy(&cmd->plugins, NULL);              /* list of references to argv[i] */
    sll_destroy(&cmd->remote_args, free);          /* list of allocated str_t */
    /* not freeing cmd here */
}

typedef struct gufi_vtab {
    sqlite3_vtab base;
    gq_cmd_t cmd;
    int fixed_schema;      /* fixed schema (gufi_vt_*) or not (gufi_vt)? */
} gufi_vtab;

struct column {
    size_t start;          /* offset to where entire column's formatted string starts */
    size_t len;            /* length of column data only (no prefix) */
    size_t data;           /* offset to where column data is */
};

typedef struct gufi_vtab_cursor {
    sqlite3_vtab_cursor base;

    popen_argv_t *output;
    char *row;             /* current row */
    size_t len;            /* length of current row */
    size_t col_count;
    struct column *cols;

    sqlite_int64 rowid;    /* current row id */
} gufi_vtab_cursor;

/* cleanup only - not freeing pCur */
static void gufi_vtab_cursor_fini(gufi_vtab_cursor *pCur) {
    free(pCur->cols);
    pCur->cols = NULL;
    pCur->col_count = 0;
    pCur->len = 0;
    free(pCur->row);
    pCur->row = NULL;
}

static const char ONE_THREAD[] = "1";

/*
 * run gufi_query
 *
 * have to fork+exec - cannot link gufi_query in without changing
 * everything to link dynamically
 */
static int gufi_query(const gq_cmd_t *cmd, popen_argv_t **output, char **errmsg) {
    size_t max_argc = 0;
    int argc = 0;
    const char **argv = NULL;
    char *flat = NULL; /* flattened command string that needs to be freed */
    char *dir_match_uid = NULL;
    char *dir_match_gid = NULL;

    if (str_exists(&cmd->remote_cmd)) {
        /* need to combine entire gufi_query command into one argument */
        max_argc = 1 + sll_get_size(&cmd->remote_args) + 1;

        argv = calloc(max_argc + 1, sizeof(cmd[0]));

        argv[argc++] = cmd->remote_cmd.data;
        sll_loop(&cmd->remote_args, node) {
            str_t *remote_arg = (str_t *) sll_node_data(node);
            argv[argc++] = remote_arg->data;
        }

        size_t size = 0;
        size_t len = 0;

        write_with_resize(&flat, &size, &len,
                          "%s ", cmd->gufi_query.data);
        write_with_resize(&flat, &size, &len,
                          "--print-tlv ");
        write_with_resize(&flat, &size, &len,
                          "-x ");

        /* no quotes around thread count */
        if (str_exists(&cmd->threads)) {
            write_with_resize(&flat, &size, &len,
                              "--threads %s ", cmd->threads.data);
        }

        /* flatten the entire gufi_query command into a single string */
        #define flatten_argv(argc, argv, flag, refstr)               \
            if (str_exists(&refstr)) {                               \
                write_with_resize(&flat, &size, &len,                \
                                  "%s \"%s\" ", flag, refstr.data);  \
            }

        flatten_argv(argc, argv, "-a",                    cmd->a);

        /* construct the rest of the gufi_query command */
        flatten_argv(argc, argv, "--min-level",           cmd->min_level);
        flatten_argv(argc, argv, "--max-level",           cmd->max_level);
        flatten_argv(argc, argv, "--path-list",           cmd->path_list);

        if (str_exists(&cmd->dir_match_uid)) {
            write_with_resize(&flat, &size, &len,
                              "--dir-match-uid=%s ",      cmd->dir_match_uid.data);
        }
        else if (cmd->dir_match_uid_set) {
            write_with_resize(&flat, &size, &len,
                              "--dir-match-uid ");
        }

        if (str_exists(&cmd->dir_match_gid)) {
            write_with_resize(&flat, &size, &len,
                              "--dir-match-gid=%s ",      cmd->dir_match_gid.data);
        }
        else if (cmd->dir_match_gid_set) {
            write_with_resize(&flat, &size, &len,
                              "--dir-match-gid ");
        }

        if (str_exists(&cmd->global_db.create)) {
            write_with_resize(&flat, &size, &len,
                              "--global-db '%s' '%s' ",
                              cmd->global_db.create.data,
                              cmd->global_db.insert.data ? cmd->global_db.insert.data : "");
        }
        flatten_argv(argc, argv, "--setup-res-col-type",  cmd->setup_res_col_type);
        flatten_argv(argc, argv, "-I",                    cmd->I);
        flatten_argv(argc, argv, "-T",                    cmd->T);
        flatten_argv(argc, argv, "-S",                    cmd->S);
        flatten_argv(argc, argv, "-E",                    cmd->E);
        flatten_argv(argc, argv, "-K",                    cmd->K);
        flatten_argv(argc, argv, "-J",                    cmd->J);
        flatten_argv(argc, argv, "-G",                    cmd->G);
        flatten_argv(argc, argv, "-F",                    cmd->F);
        flatten_argv(argc, argv, "-p",                    cmd->p);

        sll_loop(&cmd->plugins, node) {
            const char *plugin = (char *) sll_node_data(node);
            write_with_resize(&flat, &size, &len,
                              "--plugin '%s' ", plugin);
        }

        sll_loop(&cmd->no_print_errno, node) {
            const char *err = (char *) sll_node_data(node);
            write_with_resize(&flat, &size, &len,
                              "--no-print-errno '%s' ", err);
        }

        sll_loop(&cmd->external_attach, node) {
            eas_t *eas = (eas_t *) sll_node_data(node);
            write_with_resize(&flat, &size, &len,
                              "--external-attach '%s' '%s' '%s' '%s' ",
                              eas->basename.data,
                              eas->table.data,
                              eas->template_table.data,
                              eas->view.data);
        }

        sll_loop(&cmd->external_copy, node) {
            ecs_t *ecs = (ecs_t *) sll_node_data(node);
            write_with_resize(&flat, &size, &len,
                              "--external-copy '%s' '%s' ",
                              ecs->basename_pattern.data,
                              ecs->sql.data);
        }

        sll_loop(&cmd->internal_copy, node) {
            ics_t *ics = (ics_t *) sll_node_data(node);
            write_with_resize(&flat, &size, &len,
                              "--internal-copy '%s' '%s' ",
                              ics->test.data,
                              ics->copy.data);
        }

        sll_loop(&cmd->indexroots, node) {
            const char *indexroot = (char *) sll_node_data(node);
            write_with_resize(&flat, &size, &len,
                              "%s ", indexroot);
        }

        argv[argc++] = flat;
    }
    else {
        /* can keep arguments separate */

        max_argc = 37; /* 3 fixed args, 16 pairs of flags, 2 single argv flags */
        max_argc += sll_get_size(&cmd->no_print_errno) * 2;
        max_argc += sll_get_size(&cmd->plugins) * 2;
        max_argc += sll_get_size(&cmd->external_attach) * 5;
        max_argc += sll_get_size(&cmd->external_copy) * 3;
        max_argc += sll_get_size(&cmd->internal_copy) * 3;
        max_argc += sll_get_size(&cmd->indexroots);

        argv = calloc(max_argc + 1, sizeof(argv[0]));

        argv[argc++] = cmd->gufi_query.data;
        argv[argc++] = "--print-tlv";
        argv[argc++] = "-x";

        #define set_argv(argc, argv, flag, refstr)  \
            if (str_exists(&refstr)) {              \
                argv[argc++] = flag;                \
                argv[argc++] = refstr.data;         \
            }

        set_argv(argc, argv, "--threads",   cmd->threads);
        set_argv(argc, argv, "-a",          cmd->a);

        /* construct the rest of the gufi_query command */
        set_argv(argc, argv, "--min-level", cmd->min_level);
        set_argv(argc, argv, "--max-level", cmd->max_level);
        set_argv(argc, argv, "--path-list", cmd->path_list);

        if (str_exists(&cmd->dir_match_uid)) {
            size_t size = 0;
            size_t len = 0;
            write_with_resize(&dir_match_uid, &size, &len,
                              "--dir-match-uid=%s", cmd->dir_match_uid.data);
            argv[argc++] = dir_match_uid;
        }
        else if (cmd->dir_match_uid_set) {
            size_t size = 0;
            size_t len = 0;
            write_with_resize(&dir_match_uid, &size, &len,
                              "--dir-match-uid");
            argv[argc++] = dir_match_uid;
        }

        if (str_exists(&cmd->dir_match_gid)) {
            size_t size = 0;
            size_t len = 0;
            write_with_resize(&dir_match_gid, &size, &len,
                              "--dir-match-gid=%s", cmd->dir_match_gid.data);
            argv[argc++] = dir_match_gid;
        }
        else if (cmd->dir_match_gid_set) {
            size_t size = 0;
            size_t len = 0;
            write_with_resize(&dir_match_gid, &size, &len,
                              "--dir-match-gid");
            argv[argc++] = dir_match_gid;
        }

        if (str_exists(&cmd->global_db.create)) {
            argv[argc++] = "--global-db";
            argv[argc++] = cmd->global_db.create.data;
            argv[argc++] = cmd->global_db.insert.data ? cmd->global_db.insert.data : "";
        }
        set_argv(argc, argv, "--setup-res-col-type",  cmd->setup_res_col_type);
        set_argv(argc, argv, "-I",                    cmd->I);
        set_argv(argc, argv, "-T",                    cmd->T);
        set_argv(argc, argv, "-S",                    cmd->S);
        set_argv(argc, argv, "-E",                    cmd->E);
        set_argv(argc, argv, "-K",                    cmd->K);
        set_argv(argc, argv, "-J",                    cmd->J);
        set_argv(argc, argv, "-G",                    cmd->G);
        set_argv(argc, argv, "-F",                    cmd->F);
        set_argv(argc, argv, "-p",                    cmd->p);

        sll_loop(&cmd->plugins, node) {
            const char *plugin = (char *) sll_node_data(node);
            argv[argc++] = "--plugin";
            argv[argc++] = plugin;
        }

        sll_loop(&cmd->no_print_errno, node) {
            const char *err = (char *) sll_node_data(node);
            argv[argc++] = "--no-print-errno";
            argv[argc++] = err;
        }

        sll_loop(&cmd->external_attach, node) {
            eas_t *eas = (eas_t *) sll_node_data(node);
            argv[argc++] = "--external-attach";
            argv[argc++] = eas->basename.data;
            argv[argc++] = eas->table.data;
            argv[argc++] = eas->template_table.data;
            argv[argc++] = eas->view.data;
        }

        sll_loop(&cmd->external_copy, node) {
            ecs_t *ecs = (ecs_t *) sll_node_data(node);
            argv[argc++] = "--external-copy";
            argv[argc++] = ecs->basename_pattern.data;
            argv[argc++] = ecs->sql.data;
        }

        sll_loop(&cmd->internal_copy, node) {
            ics_t *ics = (ics_t *) sll_node_data(node);
            argv[argc++] = "--internal-copy";
            argv[argc++] = ics->test.data;
            argv[argc++] = ics->copy.data;
        }

        sll_loop(&cmd->indexroots, node) {
            const char *indexroot = (char *) sll_node_data(node);
            argv[argc++] = indexroot;
        }
    }

    if (cmd->verbose) {
        fprintf(stderr, "Each line is one argv[i]:\n");

        argc--; /* argc is not used after outside of here */

        fprintf(stderr, "    %s \\\n", argv[0]);
        for (int i = 1; i < argc; i++) {
            fprintf(stderr, "        %s \\\n", argv[i]);
        }
        fprintf(stderr, "        %s\n", argv[argc]);
    }

    /* pass command to popen */
    popen_argv_t *out = popen_argv(argv, 0);

    free(dir_match_gid);
    free(dir_match_uid);
    free(flat);
    free(argv);

    if (!out) {
        const int err = errno;
        *errmsg = sqlite3_mprintf("popen failed: %s (%d)", strerror(err), err);
        return SQLITE_ERROR;
    }

    *output = out;

    return SQLITE_OK;
}

/* space taken up by type and length of length */
static const size_t TLoL = sizeof(char) + sizeof(char);

/* read TLV rows terminated by newline - this only works because type is in the range [1, 5] */
static int gufi_query_read_row(gufi_vtab_cursor *pCur) {
    size_t row_len = 0;
    /* Lengths and allocation bounds use size_t to avoid signed comparisons. */
    size_t col_count = 0;

    #define ROW_PREFIX_LEN TLV_ROW_LEN_LEN + TLV_COL_COUNT_LEN

    char *buf = NULL;
    char *curr = buf;
    struct column *cols = NULL;

    const int fd = popen_argv_out(pCur->output);

    char row_prefix[ROW_PREFIX_LEN + 1] = {0};

    const ssize_t prefix_read = read_size(fd, row_prefix, ROW_PREFIX_LEN);
    switch (prefix_read) {
        case ROW_PREFIX_LEN:  /* good */
            break;
        case -1:              /* error */
        default:              /* not ROW_PREFIX_LEN */
            {
                pCur->base.pVtab->zErrMsg = sqlite3_mprintf("Error: Could not read row prefix");
            }
            goto error;
        case 0:               /* eof */
            gufi_vtab_cursor_fini(pCur);
            return SQLITE_DONE;
    }

    /* size_t row length */
    if (sscanf(row_prefix, TLV_ROW_LEN_READ_FMT, &row_len) != 1) {
        pCur->base.pVtab->zErrMsg = sqlite3_mprintf("Error: Could not parse row length from \"%.*s\"",
                                                    TLV_ROW_LEN_LEN, row_prefix);
        goto error;
    }

    /* column count */
    unsigned int encoded_col_count = 0;
    if (sscanf(row_prefix + TLV_ROW_LEN_LEN, TLV_COL_COUNT_READ_FMT,
               &encoded_col_count) != 1) {
        pCur->base.pVtab->zErrMsg = sqlite3_mprintf("Error: Could not parse column count from \"%s\"",
                                                    row_prefix + TLV_ROW_LEN_LEN);
        goto error;
    }
    /* Convert the fixed-width encoded count once it has been parsed safely. */
    col_count = encoded_col_count;

    if (row_len < ROW_PREFIX_LEN) {
        pCur->base.pVtab->zErrMsg = sqlite3_mprintf(
            "Error: Row length is smaller than its prefix");
        goto error;
    }

    row_len -= ROW_PREFIX_LEN;

    /* read the entire row into buf */
    /* buf does not contain row prefix */
    buf = malloc(row_len + 1); /* allow for NULL terminator */
    curr = buf;

    if ((row_len != 0) && (col_count > (row_len / TLoL))) {
        pCur->base.pVtab->zErrMsg = sqlite3_mprintf(
            "Error: Column count exceeds row length");
        goto error;
    }

    cols = malloc(col_count * sizeof(*cols));

    /* Use the unsigned count consistently while walking column data. */
    for (size_t i = 0; i < col_count; i++) {
        const size_t used = curr - buf;
        if ((used > row_len) || ((row_len - used) < TLoL)) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf(
                "Error: Column header exceeds row length");
            goto error;
        }

        /* column start points to type */
        cols[i].start = curr - buf;

        /* read type and length of length */
        const ssize_t tlol = read_size(fd, curr, TLoL);
        if (tlol != (ssize_t) TLoL) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf("Error: Could not read type and length of column length %u",
                                                        (unsigned int) i);
            goto error;
        }
        *curr -= '0';                /* remove '0' from the type char */

        curr++;                      /* move to length of length */
        const unsigned char encoded_len_of_len = *curr;
        if ((encoded_len_of_len < '1') ||
            (encoded_len_of_len > '9')) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf(
                "Error: Invalid column length header");
            goto error;
        }

        const size_t len_of_len = encoded_len_of_len - '0';

        curr++;                      /* move to length */

        const size_t length_offset = curr - buf;
        if ((length_offset > row_len) ||
            ((row_len - length_offset) < len_of_len)) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf(
                "Error: Column length exceeds row length");
            goto error;
        }

        /* read length */
        const ssize_t length_read = read_size(fd, curr, len_of_len);
        if ((length_read < 0) || ((size_t) length_read != len_of_len)) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf("Error: Could not read length of column %u",
                                                        (unsigned int) i);
            goto error;
        }

        /*
         * NULL terminate for sscanf()
         *
         * no need to restore char that was NULL terminated
         * because those chars have not been read yet
         */
        *(curr + len_of_len) = '\0';

        /* parse length */
        if (sscanf(curr, TLV_COL_LEN_READ_FMT, &cols[i].len) != 1) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf("Error: Could not parse length of column %u from \"%s\"",
                                                        (unsigned int) i, curr);
            goto error;
        }

        curr += len_of_len;          /* to go to start of value */

        const size_t value_offset = curr - buf;
        if ((value_offset > row_len) ||
            (cols[i].len > (row_len - value_offset))) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf(
                "Error: Column value exceeds row length");
            goto error;
        }

        const ssize_t value_read = read_size(fd, curr, cols[i].len);
        if ((value_read < 0) || ((size_t) value_read != cols[i].len)) {
            pCur->base.pVtab->zErrMsg = sqlite3_mprintf("Error: Could not read %llu octets. Got %lld",
                                                        (sqlite3_uint64) cols[i].len, (sqlite3_int64) value_read);
            goto error;
        }

        /* offset from column start, not row start */
        cols[i].data = curr - buf - cols[i].start;

        curr += cols[i].len;
    }

    if ((size_t) (curr - buf) != row_len) {
        pCur->base.pVtab->zErrMsg = sqlite3_mprintf(
            "Error: Column data does not consume the complete row");
        goto error;
    }

    pCur->row = buf;
    pCur->len = row_len;
    pCur->col_count = col_count;
    pCur->cols = cols;

    return SQLITE_ROW;

  error:
    free(cols);
    free(buf);
    gufi_vtab_cursor_fini(pCur);
    return SQLITE_ERROR;
}

/* remove starting/ending quotation marks and copy the string */
static void copy_str(str_t *refstr, char *value) {
    if (value) {
        /* don't wipe old value if new value is NULL */
        memset(refstr, 0, sizeof(*refstr));

        while ((value[0] == '\'') ||
               (value[0] == '"')) {
            value++;
        }

        refstr->data = strdup(value);
        if (refstr->data) {
            refstr->len = strlen(refstr->data);
            refstr->free = free;

            while (refstr->len &&
                   ((refstr->data[refstr->len - 1] == '\'') ||
                    (refstr->data[refstr->len - 1] == '"'))) {
                refstr->data[--refstr->len] = '\0';
            }

            if (refstr->len == 0) {
                free(refstr->data);
                refstr->data = NULL;
                refstr->free = NULL;
            }
        }
    }
}

/* generic connect function */
static int gufi_vtConnect(sqlite3 *db, void *pAux,
                          int argc, const char *const*argv,
                          sqlite3_vtab **ppVtab,
                          char **pzErr,
                          const char *schema,
                          gq_cmd_t *cmd,  /* reference to struct of pointers */
                          const int fixed_schema) {
    (void) pAux; (void) pzErr;
    (void) argc; (void) argv;

    gufi_vtab *pNew = NULL;
    const int rc = sqlite3_declare_vtab(db, schema);
    if (rc == SQLITE_OK) {
        pNew = (gufi_vtab *)sqlite3_malloc( sizeof(*pNew) );
         if ( pNew==0 ) {
             return SQLITE_NOMEM;
         }
        memset(pNew, 0, sizeof(*pNew));
        pNew->cmd = *cmd; /* ownership is transferred */
        pNew->fixed_schema = fixed_schema;
        /* sqlite3_vtab_config(db, SQLITE_VTAB_DIRECTONLY); */
        *ppVtab = &pNew->base;
    }
    else {
        gq_cmd_destroy(cmd);
    }

    return rc;
}

/* *********************************************************************** */
/*
 * GUFI Eponymous-only virtual tables/table-valued functions
 *
 * This allows for users to query single table names from GUFI trees
 * as though they were tables via the SQLite3 Virtual Table
 * Mechanism. These virtual tables act as table-valued functions, so
 * CREATE VIRTUAL TABLE is not necessary.
 *
 * The schemas of these virtual tables are fixed:
 *     SELECT path(), epath(), fpath(), path()/rpath(), level(), * FROM <table>;
 *
 * First, the UDFs added to SQLite3 by GUFI that do not require
 * internal state are added to SQLite3 when this module is loaded.
 *
 * Then, 6 virtual tables are added:
 *
 *    gufi_vt_treesummary
 *    gufi_vt_summary
 *    gufi_vt_entries
 *    gufi_vt_pentries
 *    gufi_vt_vrsummary
 *    gufi_vt_vrpentries
 *
 * These may be used like so:
 *     SELECT ...
 *     FROM gufi_vt_*('<indexroot>'[, threads, min_level, max_level, path_list, verbose, remote_cmd, remote_args])
 *     ... ;
 *
 * The following are positional arguments to each virtual table:
 *
 *     indexroots        (string; space separated paths)
 *     # of threads      (positive integer)
 *     min_level         (non-negative integer)
 *     max_level         (non-negative integer)
 *     path_list         (file path string)
 *     verbose           (0 or 1)
 *     remote_cmd        (string)
 *     remote_args       (string; space separated args)
 *
 * The index root argument is required. All of the others are
 * optional. The remote args shoud be passed in one at a time, not in
 * one string/arg i.e. 'ssh user@remote -p 2222' should be passed in
 * as gufi_vt_*(..., ssh, user@remote -p 2222). Note that the
 * remote_args will be split on space, so be careful when passing in
 * remote_args that contain space that are not arg separators.
 *
 * GUFI user defined functions (UDFs) that do not require gufi_query
 * state may be called. UDFs requiring gufi_query state (path(),
 * epath(), fpath(), and rpath()) can be accessed from the virtual
 * table by using columns with the same names.
 *
 * The schemas of all 6 of the corresponding tables and views are
 * recreated here, and thus all columns are accessible.
 */

/* positional arguments */
#define GUFI_VT_ARGS_INDEXROOT       0
#define GUFI_VT_ARGS_THREADS         1
#define GUFI_VT_ARGS_MIN_LEVEL       2
#define GUFI_VT_ARGS_MAX_LEVEL       3
#define GUFI_VT_ARGS_PATH_LIST       4
#define GUFI_VT_ARGS_VERBOSE         5
#define GUFI_VT_ARGS_REMOTE_CMD      6
#define GUFI_VT_ARGS_REMOTE_ARGS     7
#define GUFI_VT_ARGS_COUNT           8

#define GUFI_VT_ARG_COLUMNS          "indexroot TEXT HIDDEN,   " \
                                     "threads INT64 HIDDEN,    " \
                                     "min_level INT64 HIDDEN,  " \
                                     "max_level INT64 HIDDEN,  " \
                                     "path_list TEXT HIDDEN,   " \
                                     "verbose BOOLEAN HIDDEN,  " \
                                     "remote_cmd TEXT HIDDEN,  " \
                                     "remote_args TEXT HIDDEN, "

#define GUFI_VT_EXTRA_COLUMNS        "path TEXT, epath TEXT, fpath TEXT, rpath TEXT, level INT64, "
#define GUFI_VT_EXTRA_COLUMNS_SQL    "path(), epath(), fpath(), path(), level(), "
#define GUFI_VT_EXTRA_COLUMNS_SQL_VR "path(), epath(), fpath(), rpath(sname, sroll), level(), "

#define GUFI_VT_ALL_COLUMNS          GUFI_VT_ARG_COLUMNS      \
                                     GUFI_VT_EXTRA_COLUMNS

#define PENTRIES_SCHEMA(name, extra_cols)                                         \
    "CREATE TABLE " name "(" extra_cols                                           \
    "name TEXT, type TEXT, dev INT64, inode TEXT, mode INT64, nlink INT64, "      \
    "uid INT64, gid INT64, size INT64, blksize INT64, blocks INT64, "             \
    "atime INT64, mtime INT64, ctime INT64, "                                     \
    "linkname TEXT, xattr_names BLOB, crtime INT64, "                             \
    "ossint1 INT64, ossint2 INT64, ossint3 INT64, ossint4 INT64, "                \
    "osstext1 TEXT, osstext2 TEXT, pinode TEXT, ppinode TEXT"                     \
    ");"                                                                          \

#define VRSUMMARY_SCHEMA(name, extra_cols)                                        \
    "CREATE TABLE " name "(" extra_cols                                           \
    "dname TEXT, sname TEXT, sroll INT64, srollsubdirs INT64, "                   \
    "name TEXT, type TEXT, dev INT64, inode TEXT, mode INT64, nlink INT64, "      \
    "uid INT64, gid INT64, size INT64, blksize INT64, blocks INT64, "             \
    "atime INT64, mtime INT64, ctime INT64, "                                     \
    "linkname TEXT, xattr_names BLOB, "                                           \
    "crtime INT64, "                                                              \
    "totfiles INT64, totlinks INT64, "                                            \
    "minuid INT64, maxuid INT64, mingid INT64, maxgid INT64, "                    \
    "minsize INT64, maxsize INT64, totzero INT64, "                               \
    "totltk INT64, totmtk INT64, "                                                \
    "totltm INT64, totmtm INT64, "                                                \
    "totmtg INT64, totmtt INT64, "                                                \
    "totsize INT64, "                                                             \
    "minctime INT64, maxctime INT64, totctime INT64, "                            \
    "minmtime INT64, maxmtime INT64, totmtime INT64, "                            \
    "minatime INT64, maxatime INT64, totatime INT64, "                            \
    "minblocks INT64, maxblocks INT64, totblocks INT64, "                         \
    "totxattr INT64, depth INT64, "                                               \
    "mincrtime INT64, maxcrtime INT64, totcrtime INT64, "                         \
    "minossint1 INT64, maxossint1 INT64, totossint1 INT64, "                      \
    "minossint2 INT64, maxossint2 INT64, totossint2 INT64, "                      \
    "minossint3 INT64, maxossint3 INT64, totossint3 INT64, "                      \
    "minossint4 INT64, maxossint4 INT64, totossint4 INT64, "                      \
    "rectype INT64, pinode TEXT, isroot INT64, "                                  \
    "canrollup INT64, isrolledup INT64"                                           \
    ");"

#define VRPENTRIES_SCHEMA(name, extra_cols)                                       \
    "CREATE TABLE " name "(" extra_cols                                           \
    "dname TEXT, sname TEXT, dmode INT64, dnlink INT64, "                         \
    "duid INT64, dgid INT64, "                                                    \
    "dsize INT64, dblksize INT64, dblocks INT64, "                                \
    "datime INT64, dmtime INT64, dctime INT64, "                                  \
    "dlinkname TEXT, "                                                            \
    "dtotfiles INT64, dtotlinks INT64, "                                          \
    "dminuid INT64, dmaxuid INT64, dmingid INT64, dmaxgid INT64, "                \
    "dminsize INT64, dmaxsize INT64, dtotzero INT64, "                            \
    "dtotltk INT64, dtotmtk INT64, "                                              \
    "totltm INT64, dtotmtm INT64, "                                               \
    "dtotmtg INT64, dtotmtt INT64, "                                              \
    "dtotsize INT64, "                                                            \
    "dminctime INT64, dmaxctime INT64, dtotctime INT64, "                         \
    "dminmtime INT64, dmaxmtime INT64, dtotmtime INT64, "                         \
    "dminatime INT64, dmaxatime INT64, dtotatime INT64, "                         \
    "dminblocks INT64, dmaxblocks INT64, dtotblocks INT64, "                      \
    "dtotxattr INT64, ddepth INT64, "                                             \
    "dmincrtime INT64, dmaxcrtime INT64, dtotcrtime INT64, "                      \
    "sroll INT64, atroot INT64, srollsubdirs INT64, "                             \
    "name TEXT, type TEXT, dev INT64, inode TEXT, mode INT64, nlink INT64, "      \
    "uid INT64, gid INT64, "                                                      \
    "size INT64, blksize INT64, blocks INT64, "                                   \
    "atime INT64, mtime INT64, ctime INT64, "                                     \
    "linkname TEXT, xattr_names BLOB, "                                           \
    "crtime INT64, "                                                              \
    "ossint1 INT64, ossint2 INT64, ""ossint3 INT64, ossint4 INT64, "              \
    "osstext1 TEXT, osstext2 TEXT, "                                              \
    "pinode TEXT, ppinode TEXT"                                                   \
    ");"

#define SELECT_FROM(name)                                                         \
    "SELECT " GUFI_VT_EXTRA_COLUMNS_SQL "* "                                      \
    "FROM " name ";"                                                              \

#define SELECT_FROM_VR(name)                                                      \
    "SELECT " GUFI_VT_EXTRA_COLUMNS_SQL_VR "* "                                   \
    "FROM " name ";"                                                              \

/* generate xConnect function for each virtual table */
#define gufi_vt_xConnect(name, abbrev, t, s, e, vr)                               \
    static int gufi_vt_ ##abbrev ##Connect(sqlite3 *db,                           \
                                           void *pAux,                            \
                                           int argc, const char * const *argv,    \
                                           sqlite3_vtab **ppVtab,                 \
                                           char **pzErr) {                        \
        /* this is what the virtual table looks like */                           \
        /* the schema is fixed for this function */                               \
        const char schema[] =                                                     \
            name ##_SCHEMA(name, GUFI_VT_ALL_COLUMNS);                            \
                                                                                  \
        static const char select_from[]    = SELECT_FROM(name);                   \
        static const char select_from_vr[] = SELECT_FROM_VR(name);                \
                                                                                  \
        /* fixed queries */                                                       \
        gq_cmd_t cmd;                                                             \
        gq_cmd_init(&cmd);                                                        \
        copy_str(&cmd.T, (char *) (t?select_from:NULL));                          \
        copy_str(&cmd.S, (char *) (s?(vr?select_from_vr:select_from):NULL));      \
        copy_str(&cmd.E, (char *) (e?(vr?select_from_vr:select_from):NULL));      \
                                                                                  \
        return gufi_vtConnect(db, pAux, argc, argv, ppVtab, pzErr,                \
                              schema, &cmd, 1);                                   \
    }

/* generate xConnect for each table/view */
gufi_vt_xConnect(TREESUMMARY, T,   1, 0, 0, 0)
gufi_vt_xConnect(SUMMARY,     S,   0, 1, 0, 0)
gufi_vt_xConnect(ENTRIES,     E,   0, 0, 1, 0)
gufi_vt_xConnect(PENTRIES,    P,   0, 0, 1, 0)
gufi_vt_xConnect(VRSUMMARY,   VRS, 0, 1, 0, 1)
gufi_vt_xConnect(VRPENTRIES,  VRP, 0, 0, 1, 1)

/* *********************************************************************** */

/* *********************************************************************** */
/*
 * GUFI Generic Virtual Table
 *
 * This is intended for power users to be able to run arbitrary
 * queries and generate virtual tables with arbitrary result
 * columns. In order to achieve this, users MUST run "CREATE VIRTUAL
 * TABLE" to create the virtual table before querying it. The virtual
 * table should preferably to the temp namespace:
 *
 *     CREATE VIRTUAL TABLE temp.gufi
 *     USING gufi_vt(threads=2, E='SELECT * FROM pentries;', index=path);
 *
 * Most arguments should be key=value pairs. The allowed keys are:
 *     remote_cmd              = '<command to forward this run of gufi_query to a remote (e.g. ssh)>'
 *     remote_arg              = '<single argv[i] passed to remote_cmd before gufi_query (e.g. user@remote)>'
 *     gufi_query              = <gufi_query executable> (if not found in PATH)
 *     n or threads            =  <positive integer>
 *     a                       =  <0|1|2> (see gufi_query)
 *     min_level               =  <non-negative integer>
 *     max_level               =  <non-negative integer>
 *     dir_match_uid           =  <uid> (if just want euid, pass in no value i.e. dir_match_uid=)
 *     dir_match_gid           =  <gid> (if just want egid, pass in no value i.e. dir_match_gid=)
 *     global_db_create        = '<Create SQL>'
 *     global_db_insert        = '<Insert SQL>'
 *     setup_res_col_type      = '<SQL>' (set up single temporary table to make columns available for getting result column types)
 *     I                       = '<SQL>'
 *     T                       = '<SQL>'
 *     S                       = '<SQL>'
 *     E                       = '<SQL>'
 *     K                       = '<SQL>'
 *     J                       = '<SQL>'
 *     G                       = '<SQL>'
 *     F                       = '<SQL>'
 *     path_list               = '<file path>'
 *     p                       = '<source path for use with spath()>'
 *     Q or external_attach    = '<basename> <table> <template>.<table> <view>'
 *     external_copy           = '<basename pattern> <SQL>'
 *     internal_test            = '<SQL>'
 *     internal_copy            = '<SQL>'
 *     plugin                  = '<entrypoint>:<gufi_query plugin library path>'
 *     no_print_errno          = errno number (range: [1, 255])
 *     index                   = '<path>' (can also pass in without the key)
 *     verbose/VERBOSE         =  <0|1>
 *
 * Notes:
 *     - Arguments without '=' are considered index paths
 *     - Arguments may appear in any order.
 *     - String arguments do not have to be quoted, but should be.
 *       String arguments can be quoted with single or double
 *       quotes. Single quotes are recommended in order to make sure
 *       SQLite3 does not interpret them as column names by accident.
 *     - If there are duplicate arguments, the right-most duplicate will be used
 *           - The following are exceptions and all values will be used in the order they appear:
 *                 - remote_arg
 *                 - plugin
 *                 - Q or external_attach
 *                 - external_copy
 *                 - internal_test
 *                 - internal_copy
 *                 - index
 *     - At least one of T, S, or E must be passed in
 *     - When determining the virtual table's schema, there are two separate cases:
 *           - If NOT aggregating, the query that is processed latest will be used:
 *                 - If T is passed in, but not S or E, it will be used
 *                 - If S is passed in, but not E, it will be used
 *                 - If E is passed in, it will be used
 *           - If aggregating (K is passed in), the G SQL will be used
 *           - If using plugin generated tables/views, aggregation must be used
 *             because those tables/views don't exist when column types are checked
 *     - Most bad values are not checked until the first SELECT is
 *       performed, which is when the arguments are passed to gufi_query
 *     - xattr processing is always enabled
 *
 * Then, SELECT from the virtual table
 *
 *    SELECT * FROM gufi;
 *
 * Notes:
 *     - If the query that was used to generate the schema modified a
 *       column WITHOUT aliasing it, the column will be available as
 *       the original string:
 *
 *           CREATE VIRTUAL TABLE temp.gufi
 *           USING gufi_vt(E="SELECT path() || '/' || name FROM pentries", ...);
 *
 *           SELECT "path() || '/' || name" FROM gufi;
 *
 *     - If the query that was used to generate the schema modified a
 *       column AND aliased it, the column will be available as the
 *       alias:
 *
 *           CREATE VIRTUAL TABLE temp.gufi
 *           USING gufi_vt(E="SELECT path() || '/' || name AS fullpath FROM pentries", ...);
 *
 *           SELECT fullpath FROM gufi;
 *
 *     - Due to how the virtual table schema interacts with gufi_query
 *       output, there are behaviors that should be noted:
 *           - If T or S is used when E is used, and the T
 *             or S returns has more columns than E, they will be dropped.
 *
 *                 CREATE VIRTUAL TABLE temp.gufi
 *                 USING gufi_vt(S="SELECT name, size, atime, mtime, ctime FROM summary",
 *                               E="SELECT name, size FROM pentries", ...);
 *
 *                 SELECT * FROM gufi;
 *
 *                 Only name and size for output from S will be printed
 *
 *           - Additionally, the T and S columns will be mapped into E's columns.
 *
 *                 CREATE VIRTUAL TABLE temp.gufi
 *                 USING gufi_vt(S="size, name FROM summary",
 *                               E="SELECT name, size FROM pentries", ...);
 *
 *                 SELECT * FROM gufi;
 *
 *                 Output from S will show integer followed by text, instead
 *                 of text followed by integer
 *
 *           - If selecting a column further right than is available due to
 *             the number of columns in an output row being different, NULL
 *             will be returned:
 *
 *                 CREATE VIRTUAL TABLE temp.gufi
 *                 USING gufi_vt(S="name FROM summary",
 *                               E="SELECT name, size FROM pentries", ...);
 *
 *                 SELECT size FROM gufi;
 *
 *                 Rows from S should print a blank column,
 *                 while rows from E will have both
 */

static int get_cols(sqlite3 *db, str_t *sql, int **types,
                    char ***names, size_t **lens, int *cols) {
    int type_cols = 0;
    if ((get_col_types(db, sql, types, &type_cols) != 0) ||
        (get_col_names(db, sql, names, lens, cols) != 0)) {
        return 1;
    }

    /*
     * double check that types and names have the same number of columns
     *
     * this should never be true
     */
    return (type_cols != *cols);
}

/* parse Q='<basename> <table> <template.table> <view>' */
static int parse_external_attach_args(sll_t *external_attach, char *arg) {
    char *saveptr  = NULL;
    char *basename = strtok_r(arg,  " ", &saveptr);
    char *table    = strtok_r(NULL, " ", &saveptr);
    char *template = strtok_r(NULL, " ", &saveptr);
    char *view     = strtok_r(NULL, " ", &saveptr);

    if (!basename || !table || !template || !view) {
        return -1;
    }

    eas_t *eas = calloc(1, sizeof(*eas));
    copy_str(&eas->basename,       basename);
    copy_str(&eas->table,          table);
    copy_str(&eas->template_table, template);
    copy_str(&eas->view,           view);

    sll_push_back(external_attach, eas);

    return 0;
}

/* parse external_copy='<basename pattern> <SQL>' */
static int parse_external_copy_args(sll_t *external_copy, char *arg) {
    char *sql              = NULL;
    char *basename_pattern = strtok_r(arg,  " ", &sql);

    if (!basename_pattern || !sql) {
        return -1;
    }

    ecs_t *ecs = calloc(1, sizeof(*ecs));
    copy_str(&ecs->basename_pattern, basename_pattern);
    copy_str(&ecs->sql,              sql);

    if (!str_exists(&ecs->basename_pattern) || !str_exists(&ecs->sql)) {
        free(ecs);
        return -1;
    }

    sll_push_back(external_copy, ecs);

    return 0;
}

/* add one half of an internal-copy pair */
static int parse_internal_copy_arg(sll_t *internal_copy, ics_t **latest,
                                   char *arg, const int test) {
    ics_t *ics = sll_get_size(internal_copy)?
        (ics_t *) sll_node_data(sll_tail_node(internal_copy)) : NULL;

    if (test) {
        if (ics && !str_exists(&ics->copy)) {
            return -1;
        }

        ics = calloc(1, sizeof(*ics));
        sll_push_back(internal_copy, ics);
    }
    else if (!ics || str_exists(&ics->copy)) {
        return -1;
    }

    str_t *dst = test?&ics->test:&ics->copy;
    copy_str(dst, arg);
    *latest = ics;
    return str_exists(dst)?0:-1;
}

static int gufi_vtpu_xConnect(sqlite3 *db,
                              void *pAux,
                              int argc, const char * const *argv,
                              sqlite3_vtab **ppVtab,
                              char **pzErr) {
    gq_cmd_t cmd;
    ics_t *latest_internal_copy = NULL;
    gq_cmd_init(&cmd);

    copy_str(&cmd.threads, (char *) ONE_THREAD);

    /* parse args */
    for (int i = 3; i < argc; i++) {
        char *value = NULL;
        char *key   = strtok_r((char *) argv[i], "=", &value);
        const size_t len = strlen(key);

        /* assume this is an index path */
        if (!value || (value == (key + len))) {
            /* clean up indexroot */
            str_t ir;
            copy_str(&ir, (char *) argv[i]);
            sll_push_back(&cmd.indexroots, (char *) ir.data);
            continue;
        }

        if (len == 1) {
            switch (*key) {
                case 'n':
                    /* let gufi_query check value */
                    copy_str(&cmd.threads, value);
                    break;
                case 'a':
                    /* let gufi_query check value */
                    copy_str(&cmd.a, value);
                    break;
                case 'I':
                    copy_str(&cmd.I, value);
                    break;
                case 'T':
                    copy_str(&cmd.T, value);
                    break;
                case 'S':
                    copy_str(&cmd.S, value);
                    break;
                case 'E':
                    copy_str(&cmd.E, value);
                    break;
                case 'K':
                    copy_str(&cmd.K, value);
                    break;
                case 'J':
                    copy_str(&cmd.J, value);
                    break;
                case 'G':
                    copy_str(&cmd.G, value);
                    break;
                case 'F':
                    copy_str(&cmd.F, value);
                    break;
                case 'p':
                    copy_str(&cmd.p, value);
                    break;
                case 'Q':
                    if (parse_external_attach_args(&cmd.external_attach, value) != 0) {
                        *pzErr = sqlite3_mprintf("Bad external attach database args");
                        gq_cmd_destroy(&cmd);
                        return SQLITE_MISUSE;
                    }
                    break;
                default:
                    *pzErr = sqlite3_mprintf("Unknown argument: %c", *key);
                    gq_cmd_destroy(&cmd);
                    return SQLITE_MISUSE;
            }
        }
        else if (strncmp(key, "index", 6) == 0) {
            /* clean up indexroot */
            str_t ir;
            copy_str(&ir, value);
            sll_push_back(&cmd.indexroots, (char *) ir.data);
        }
        else if (strncmp(key, "plugin", 7) == 0) {
            /* clean up plugin */
            str_t plugin;
            copy_str(&plugin, value);
            sll_push_back(&cmd.plugins, (char *) plugin.data);
        }
        else if (strncmp(key, "threads", 8) == 0) {
            /* let gufi_query check value */
            copy_str(&cmd.threads, value);
        }
        else if ((strncmp(key, "verbose", 8) == 0) ||
                 (strncmp(key, "VERBOSE", 8) == 0)) {
            if (sscanf(value, "%d", &cmd.verbose) != 1) {
                *pzErr = sqlite3_mprintf("Bad verbose value: %s", value);
                gq_cmd_destroy(&cmd);
                return SQLITE_MISUSE;
            }
        }
        else if (strncmp(key, "min_level", 10) == 0) {
            /* let gufi_query check value */
            copy_str(&cmd.min_level, value);
        }
        else if (strncmp(key, "max_level", 10) == 0) {
            /* let gufi_query check value */
            copy_str(&cmd.max_level, value);
        }
        else if (strncmp(key, "path_list", 10) == 0) {
            copy_str(&cmd.path_list, value);
        }
        else if (strncmp(key, "gufi_query", 11) == 0) {
            copy_str(&cmd.gufi_query, value);
        }
        else if (strncmp(key, "remote_cmd", 11) == 0) {
            copy_str(&cmd.remote_cmd, value);
        }
        else if (strncmp(key, "remote_arg", 11) == 0) {
            str_t *remote_arg = calloc(1, sizeof(*remote_arg));
            copy_str(remote_arg, value);
            sll_push_back(&cmd.remote_args, remote_arg);
        }
        else if (strncmp(key, "dir_match_uid", 14) == 0) {
            /* let gufi_query check value */
            copy_str(&cmd.dir_match_uid, value);
            cmd.dir_match_uid_set = 1;
        }
        else if (strncmp(key, "dir_match_gid", 14) == 0) {
            /* let gufi_query check value */
            copy_str(&cmd.dir_match_gid, value);
            cmd.dir_match_gid_set = 1;
        }
        else if (strncmp(key, "external_copy", 14) == 0) {
            if (parse_external_copy_args(&cmd.external_copy, value) != 0) {
                *pzErr = sqlite3_mprintf("Bad external copy database args");
                gq_cmd_destroy(&cmd);
                return SQLITE_MISUSE;
            }
        }
        else if (strncmp(key, "internal_copy", 14) == 0) {
            if (parse_internal_copy_arg(&cmd.internal_copy, &latest_internal_copy, value, 0) != 0) {
                *pzErr = sqlite3_mprintf("Bad internal copy SQL");
                gq_cmd_destroy(&cmd);
                return SQLITE_MISUSE;
            }
        }
        else if (strncmp(key, "internal_test", 14) == 0) {
            if (parse_internal_copy_arg(&cmd.internal_copy, &latest_internal_copy, value, 1) != 0) {
                *pzErr = sqlite3_mprintf("Bad internal test SQL");
                gq_cmd_destroy(&cmd);
                return SQLITE_MISUSE;
            }
        }
        else if (strncmp(key, "no_print_errno", 15) == 0) {
            str_t err;
            copy_str(&err, value);
            sll_push_back(&cmd.no_print_errno, (char *) err.data);
        }
        else if (strncmp(key, "external_attach", 16) == 0) {
            if (parse_external_attach_args(&cmd.external_attach, value) != 0) {
                *pzErr = sqlite3_mprintf("Bad external attach database args");
                gq_cmd_destroy(&cmd);
                return SQLITE_MISUSE;
            }
        }
        else if (strncmp(key, "global_db_create", 17) == 0) {
            copy_str(&cmd.global_db.create, value);
        }
        else if (strncmp(key, "global_db_insert", 17) == 0) {
            copy_str(&cmd.global_db.insert, value);
        }
        else if (strncmp(key, "setup_res_col_type", 19) == 0) {
            copy_str(&cmd.setup_res_col_type, value);
        }
        else {
            *pzErr = sqlite3_mprintf("Unknown key: %s", key);
            gq_cmd_destroy(&cmd);
            return SQLITE_CONSTRAINT;
        }
    }

    if (latest_internal_copy &&
        (!str_exists(&latest_internal_copy->test) ||
         !str_exists(&latest_internal_copy->copy))) {
        *pzErr = sqlite3_mprintf("Each internal_test must have a matching internal_copy");
        gq_cmd_destroy(&cmd);
        return SQLITE_MISUSE;
    }

    if (!sll_get_size(&cmd.indexroots) && !str_exists(&cmd.path_list)) {
        *pzErr = sqlite3_mprintf("Missing indexroot or path_list");
        gq_cmd_destroy(&cmd);
        return SQLITE_CONSTRAINT;
    }

    struct input in = {0};

    /* convert aggregated list of --plugin strings to a struct plugins */
    if (args_to_plugins(&cmd.plugins, &in.plugins, 1) != sll_get_size(&cmd.plugins)) {
        gq_cmd_destroy(&cmd);
        input_fini(&in);
        return SQLITE_CONSTRAINT;
    }

    if (plugins_check_type(&in.plugins, PLUGIN_QUERY) != in.plugins.count) {
        plugins_destroy(&in.plugins);
        gq_cmd_destroy(&cmd);
        input_fini(&in);
        return SQLITE_CONSTRAINT;
    }

    if (plugins_global_init(&in.plugins, &in) != in.plugins.count) {
        plugins_destroy(&in.plugins);
        gq_cmd_destroy(&cmd);
        input_fini(&in);
        return SQLITE_CONSTRAINT;
    }

    /* get result column types */

    in.process_xattrs = 1;
    in.source_prefix = cmd.p;
    struct work work = {0}; /* unused */

    /* make sure all setup tables are placed into a different db */
    /* this should never fail */
    sqlite3 *tempdb = opendb(SQLITE_MEMORY, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE,
                             0, 0, create_dbdb_tables, NULL); /* not initializing extensions here */
    if (!tempdb) {
        plugins_global_exit(&in.plugins, &in);
        plugins_destroy(&in.plugins);
        gq_cmd_destroy(&cmd);
        input_fini(&in);
        return SQLITE_CONSTRAINT;
    }

    sqlite3_pcre2_init(tempdb, NULL, SQLITE_API_ROUTINES);
    augment_db(tempdb, SQLITE_API_ROUTINES);

    /* create a common read-only database to all threads */
    sqlite3 *global_db = NULL;
    if (set_up_global_db(&cmd.global_db.create, &cmd.global_db.insert, &global_db, SQLITE_API_ROUTINES, 0) != 0) {
        closedb(tempdb);
        plugins_destroy(&in.plugins);
        gq_cmd_destroy(&cmd);
        input_fini(&in);
        return SQLITE_CONSTRAINT;
    }

    if (global_db) {
        /* attach to the db after initializing the global db */
        if (!attachdb_raw(GUFI_QUERY_GLOBAL_DB_FILENAME, tempdb,
                          GUFI_QUERY_GLOBAL_DB_ATTACHNAME, 1, NULL)) {
            closedb(global_db);
            closedb(tempdb);
            plugins_destroy(&in.plugins);
            gq_cmd_destroy(&cmd);
            input_fini(&in);
            return SQLITE_CONSTRAINT;
        }
    }

    aqfctx_t ctx = {
        .in = &in,
        .work = &work,
    };
    addqueryfuncs(tempdb);
    addqueryfuncs_with_context(tempdb, &ctx);

    /* copy SQL strings from cmd to in for setup_discovery_db() */
    in.sql.init = cmd.I;
    if (str_exists(&cmd.T)) {
        in.sql.tsum = cmd.T;
    }
    in.sql.setup_res_col_types = cmd.setup_res_col_type;

    /* single setup path for this vtable instance, so slot 0 */
    if (setup_discovery_db(tempdb, &in) != 0) {
        plugins_ctx_exit(&in.plugins, tempdb, 0);
        plugins_thread_exit(&in.plugins, tempdb, 0);
        plugins_global_exit(&in.plugins, &in);
        plugins_destroy(&in.plugins);
        gq_cmd_destroy(&cmd);
        input_fini(&in);
        closedb(global_db);
        closedb(tempdb);
        return SQLITE_CONSTRAINT;
    }

    int cols = 0;
    int *types = NULL;
    char **names = NULL;
    size_t *lens = NULL;

    /* if not aggregating, get types for T, S, or E */
    if (!str_exists(&cmd.K)) {
        int rc = -1; /* get_cols returns 0 or 1, so -1 means SQL was not provided */

        if (str_exists(&cmd.T) && !str_exists(&cmd.S) && !str_exists(&cmd.E)) {
            rc = get_cols(tempdb, &cmd.T, &types, &names, &lens, &cols);
        }
        else if (str_exists(&cmd.S) && !str_exists(&cmd.E)) {
            rc = get_cols(tempdb, &cmd.S, &types, &names, &lens, &cols);
        }
        else if (str_exists(&cmd.E)) {
            rc = get_cols(tempdb, &cmd.E, &types, &names, &lens, &cols);
        }

        if (rc == -1) {
            *pzErr = sqlite3_mprintf("Need at least one of T/S/E when not aggregating");
            goto done;
        }
        else if (rc == 1) {
            *pzErr = sqlite3_mprintf("Could not get column types");
            goto done;
        }
    }
    /* types for G */
    else {
        /* run -K so -G can pull the final columns */
        char *err = NULL;
        if (sqlite3_exec(tempdb, cmd.K.data, NULL, NULL, &err) != SQLITE_OK) {
            *pzErr = sqlite3_mprintf("-K SQL failed while getting columns types: %s", err);
            sqlite3_free(err);
            goto done;
        }
        if (get_cols(tempdb, &cmd.G, &types, &names, &lens, &cols) != 0) {
            *pzErr = sqlite3_mprintf("Failed to get column types of -G");
            goto done;
        }
    }

  done:
    ;
    char *schema = NULL;
    size_t schema_size = 0;
    size_t schema_len = 0;

    if (!*pzErr) {
        static const char *SQL_TYPES[] = {
            NULL,
            "INTEGER",
            "FLOAT",
            "TEXT",
            "BLOB",
            "NULL"
        };

        if (write_with_resize(&schema, &schema_size, &schema_len,
                              "CREATE TABLE x(") != 0) {
            *pzErr = sqlite3_mprintf("Could not allocate virtual table schema");
        }

        for (int c = 0; c < cols; c++) {
            if (!*pzErr &&
                (write_with_resize(&schema, &schema_size, &schema_len,
                                   "\"%s\" %s, ",
                                   names[c], SQL_TYPES[types[c]]) != 0)) {
                *pzErr = sqlite3_mprintf(
                    "Could not allocate virtual table schema");
            }
            free(names[c]);
        }

        if (!*pzErr) {
            schema_len -= 2; /* remove trailing ", " */
            schema[schema_len] = '\0';
            write_with_resize(&schema, &schema_size, &schema_len, ");");
        }

        free(lens);
        free(names);
        free(types);
    }

    plugins_ctx_exit(&in.plugins, tempdb, 0);
    plugins_thread_exit(&in.plugins, tempdb, 0);
    plugins_global_exit(&in.plugins, &in);
    plugins_destroy(&in.plugins);

    closedb(global_db);

    closedb(tempdb);
    input_fini(&in);

    if (!*pzErr) {
        const int rc = gufi_vtConnect(db, pAux, argc, argv, ppVtab, pzErr,
                                      schema, &cmd, 0);
        free(schema);
        return rc;
    }

    free(schema);
    gq_cmd_destroy(&cmd);
    return SQLITE_ERROR;
}

/* different address to get real virtual table */
static int gufi_vtpu_xCreate(sqlite3 *db,
                             void *pAux,
                             int argc, const char * const *argv,
                             sqlite3_vtab **ppVtab,
                             char **pzErr) {
    return gufi_vtpu_xConnect(db, pAux, argc, argv,
                              ppVtab, pzErr);
}
/* *********************************************************************** */

/*
 * Each hidden column is assigned a 1-based argv position in xFilter. The
 * plan bitmask encodes the column->position mapping using 4 bits per column
 * (enough for positions 1..8), packed into idxNum so xFilter can decode it.
 */
#define GUFI_VT_PLAN_BITS 4U
#define GUFI_VT_PLAN_MASK ((1U << GUFI_VT_PLAN_BITS) - 1U)

/* Return the 1-based xFilter argv position assigned to a hidden column. */
static int gufi_vt_plan_arg(const int idx_num, const int column) {
    const uint32_t plan = (uint32_t) idx_num;
    const unsigned int shift = (unsigned int) column * GUFI_VT_PLAN_BITS;
    return (int) ((plan >> shift) & GUFI_VT_PLAN_MASK);
}

/* Resolve a hidden-column value from the sparse xBestIndex assignment. */
static sqlite3_value *gufi_vt_filter_value(const int idx_num, const int column,
                                           const int argc, sqlite3_value **argv) {
    const int position = gufi_vt_plan_arg(idx_num, column);
    if ((position < 1) || (position > argc)) {
        return NULL;
    }

    return argv[position - 1];
}

static int gufi_vtBestIndex(sqlite3_vtab *tab,
                            sqlite3_index_info *pIdxInfo) {
    gufi_vtab *vtab = (gufi_vtab *) tab;
    if (!vtab->fixed_schema) {
        pIdxInfo->idxNum = 0;
        pIdxInfo->estimatedCost = 1000000;
        pIdxInfo->estimatedRows = 1;
    }
    else {
        uint32_t plan = 0;
        int next_arg = 1;

        /*
         * The hidden arguments are positional. Only advertise a contiguous
         * prefix so xFilter() receives the same argument layout it parses.
         * Constraints after the first missing position remain for SQLite to
         * evaluate rather than being silently ignored by xFilter().
         */
        for (int column = 0; column < GUFI_VT_ARGS_COUNT; column++) {
            int constraint_index = -1;
            for (int i = 0; i < pIdxInfo->nConstraint; i++) {
                const struct sqlite3_index_constraint *constraint =
                    &pIdxInfo->aConstraint[i];
                if (constraint->usable &&
                    (constraint->op == SQLITE_INDEX_CONSTRAINT_EQ) &&
                    (constraint->iColumn == column)) {
                    constraint_index = i;
                    break;
                }
            }

            if (constraint_index < 0) {
                break;
            }

            const unsigned int shift = (unsigned int) column * GUFI_VT_PLAN_BITS;
            pIdxInfo->aConstraintUsage[constraint_index].argvIndex = next_arg;
            pIdxInfo->aConstraintUsage[constraint_index].omit = 1;
            plan |= (uint32_t) next_arg << shift;
            next_arg++;
        }

        /* An indexroot prefix or a configured path list is required. */
        if ((((plan >> (GUFI_VT_ARGS_INDEXROOT * GUFI_VT_PLAN_BITS)) &
              GUFI_VT_PLAN_MASK) == 0) && !str_exists(&vtab->cmd.path_list)) {
            return SQLITE_CONSTRAINT;
        }

        pIdxInfo->idxNum = (int) plan;
        const int has_indexroot =
            (((plan >> (GUFI_VT_ARGS_INDEXROOT * GUFI_VT_PLAN_BITS)) &
              GUFI_VT_PLAN_MASK) != 0);
        pIdxInfo->estimatedCost = has_indexroot ? 1.0 : 1000000.0;
        pIdxInfo->estimatedRows = 1;
    }

    return SQLITE_OK;
}

static int gufi_vtDisconnect(sqlite3_vtab *pVtab) {
    gufi_vtab *vtab = (gufi_vtab *) pVtab;
    gq_cmd_destroy(&vtab->cmd);
    sqlite3_free(pVtab);
    return SQLITE_OK;
}

static int gufi_vtOpen(sqlite3_vtab *p, sqlite3_vtab_cursor **ppCursor) {
    (void) p;
    gufi_vtab_cursor *pCur = sqlite3_malloc( sizeof(*pCur) );
     if ( pCur==0 ) {
         return SQLITE_NOMEM;
     }
    memset(pCur, 0, sizeof(*pCur));
    *ppCursor = &pCur->base;
    return SQLITE_OK;
}

static int gufi_vtClose(sqlite3_vtab_cursor *cur) {
    gufi_vtab_cursor *pCur = (gufi_vtab_cursor *) cur;
    gufi_vtab_cursor_fini(pCur);
    popen_argv_close(pCur->output);
    pCur->output = NULL;
    sqlite3_free(cur);
    return SQLITE_OK;
}

static int gufi_vtEof(sqlite3_vtab_cursor *cur);

static int gufi_vtFilter(sqlite3_vtab_cursor *cur,
                         int idxNum, const char *idxStr,
                         int argc, sqlite3_value **argv) {
    (void) idxStr;

    gufi_vtab_cursor *pCur = (gufi_vtab_cursor *) cur;
    gufi_vtab *vtab = (gufi_vtab *) cur->pVtab;

    /* gufi_vt_* */
    if (vtab->fixed_schema) {
        /*
         * clear per-query state from previous filter calls; the pointers
         * reference SQLite's internal buffers which are not owned by us
         */
        sll_destroy(&vtab->cmd.indexroots, NULL);
        sll_init(&vtab->cmd.indexroots);
        sll_destroy(&vtab->cmd.remote_args, free);
        sll_init(&vtab->cmd.remote_args);
        str_free_existing(&vtab->cmd.threads);
        str_free_existing(&vtab->cmd.min_level);
        str_free_existing(&vtab->cmd.max_level);
        str_free_existing(&vtab->cmd.path_list);
        str_free_existing(&vtab->cmd.remote_cmd);

        /* An indexroot constraint is optional when a path list is supplied. */
        sqlite3_value *indexroot_value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_INDEXROOT, argc, argv);
        char *indexroots = indexroot_value ? (char *) sqlite3_value_text(indexroot_value) : NULL;
        if (!indexroots && !str_exists(&vtab->cmd.path_list) &&
            !gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_PATH_LIST, argc, argv)) {
            vtab->base.zErrMsg = sqlite3_mprintf("Missing index");
            return SQLITE_CONSTRAINT;
        }

        if (indexroots) {
            char *saveptr = NULL;
            char *indexroot = strtok_r(indexroots, " ", &saveptr);
            while (indexroot) {
                str_t ir;
                copy_str(&ir, indexroot);
                sll_push_back(&vtab->cmd.indexroots, (char *) ir.data);
                indexroot = strtok_r(NULL, " ", &saveptr);
            }
        }

        copy_str(&vtab->cmd.threads, (char *) ONE_THREAD);
        sqlite3_value *value = NULL;
        if ((value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_THREADS, argc, argv))) {
            char *threads = (char *) sqlite3_value_text(value);
            if (threads) {
                copy_str(&vtab->cmd.threads, threads);
            }

            if ((value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_MIN_LEVEL, argc, argv))) {
                char *min_level_str = (char *) sqlite3_value_text(value);
                if (min_level_str) {
                    copy_str(&vtab->cmd.min_level, min_level_str);
                }

                if ((value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_MAX_LEVEL, argc, argv))) {
                    char *max_level_str = (char *) sqlite3_value_text(value);
                    if (max_level_str) {
                        copy_str(&vtab->cmd.max_level, max_level_str);
                    }

                    if ((value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_PATH_LIST, argc, argv))) {
                        copy_str(&vtab->cmd.path_list, (char *) sqlite3_value_text(value));

                        if ((value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_VERBOSE, argc, argv))) {
                            char *verbose_str = (char *) sqlite3_value_text(value);
                            if (verbose_str) {
                                int verbose = 0;
                                if (sscanf(verbose_str, "%d", &verbose) != 1) {
                                    vtab->base.zErrMsg = sqlite3_mprintf("Bad verbose value: '%s'", verbose_str);
                                    return SQLITE_CONSTRAINT;
                                }

                                vtab->cmd.verbose = verbose;
                            }

                            if ((value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_REMOTE_CMD, argc, argv))) {
                                copy_str(&vtab->cmd.remote_cmd, (char *) sqlite3_value_text(value));

                                if ((value = gufi_vt_filter_value(idxNum, GUFI_VT_ARGS_REMOTE_ARGS, argc, argv))) {
                                    char *remote_args = (char *) sqlite3_value_text(value);
                                    if (remote_args) {
                                        char *saveptr = NULL;
                                        char *remote_arg = strtok_r(remote_args, " ", &saveptr); /* skip multiple contiguous spaces */
                                        while (remote_arg) {
                                            str_t *ra = calloc(1, sizeof(*ra));
                                            copy_str(ra, remote_arg);
                                            sll_push_back(&vtab->cmd.remote_args, ra);
                                            remote_arg = strtok_r(NULL, " ", &saveptr);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /* kick off gufi_query */
    const int rc = gufi_query(&vtab->cmd, &pCur->output, &vtab->base.zErrMsg);
    if (rc != SQLITE_OK) {
        return SQLITE_ERROR;
    }

    pCur->rowid = 0;
    pCur->row = NULL;
    pCur->len = 0;
    free(pCur->cols);
    pCur->cols = NULL;

    /* wait for the first line */
    const int row_rc = gufi_query_read_row(pCur);
    if (row_rc != SQLITE_ROW) {
        const int ret = popen_argv_close(pCur->output);
        pCur->output = NULL;
        if ((row_rc != SQLITE_DONE) || ret) {
            return SQLITE_ERROR;
        }
    }

    return SQLITE_OK;
}

static int gufi_vtNext(sqlite3_vtab_cursor *cur) {
    gufi_vtab_cursor *pCur = (gufi_vtab_cursor *) cur;
    gufi_vtab_cursor_fini(pCur);

    /* if no more to read or error, don't increment rowid */
    const int rc = gufi_query_read_row(pCur);
    if (rc == SQLITE_ROW) {
        pCur->rowid++;
        return SQLITE_OK;
    }
    return (rc == SQLITE_DONE)?SQLITE_OK:rc;
}

static int gufi_vtEof(sqlite3_vtab_cursor *cur) {
    gufi_vtab_cursor *pCur = (gufi_vtab_cursor *) cur;

    const int eof = (pCur->len == 0);
    if (eof) {
        popen_argv_close(pCur->output);
        pCur->output = NULL;
    }

    return eof;
}

static int gufi_vtColumn(sqlite3_vtab_cursor *cur,
                         sqlite3_context *ctx,
                         int N) {
    gufi_vtab_cursor *pCur = (gufi_vtab_cursor *) cur;

    gufi_vtab *pVtab = (gufi_vtab *) cur->pVtab;

    /*
     * if this row came from a query that was not the query that was
     * used to generate the virtual table's schema, and the position
     * of the selected column is past what is available in this row,
     * return NULL
     */
    const int fixed_columns = pVtab->fixed_schema ? GUFI_VT_ARGS_COUNT : 0;
    /* SQLite supplies a signed column index; validate it before conversion. */
    if (N < fixed_columns) {
        sqlite3_result_null(ctx);
        return SQLITE_OK;
    }

    const size_t idx = (size_t) (N - fixed_columns);
    if (idx >= pCur->col_count) {
        sqlite3_result_null(ctx);
        return SQLITE_OK;
    }

    struct column *col = &pCur->cols[idx];
    const char *buf = pCur->row + col->start;
    const char type = *buf;
    const size_t len = col->len;
    const char *value = buf + col->data;

    const char orig = value[len];
    ((char *)value)[len] = '\0';

    switch (type) {
        case SQLITE_INTEGER:
            {
                int64_t val = 0;
                if (sscanf(value, "%" PRId64, &val) == 1) {
                    sqlite3_result_int64(ctx, val);
                }
                else {
                    sqlite3_result_text(ctx, value, len, SQLITE_TRANSIENT);
                }
            }
            break;
        case SQLITE_FLOAT:
            {
                double val = 0;
                if (sscanf(value, "%lf", &val) == 1) {
                    sqlite3_result_double(ctx, val);
                }
                else {
                    sqlite3_result_text(ctx, value, len, SQLITE_TRANSIENT);
                }
            }
            break;
        case SQLITE_TEXT:
            sqlite3_result_text(ctx, value, len, SQLITE_TRANSIENT);
            break;
        case SQLITE_BLOB:
            sqlite3_result_blob(ctx, value, len, SQLITE_TRANSIENT);
            break;
        case SQLITE_NULL:
        default:
            sqlite3_result_text(ctx, value, len, SQLITE_TRANSIENT);
            break;
    }

    ((char *)value)[len] = orig;

    return SQLITE_OK;
}

static int gufi_vtRowid(sqlite3_vtab_cursor *cur, sqlite_int64 *pRowid) {
    gufi_vtab_cursor *pCur = (gufi_vtab_cursor *) cur;
    *pRowid = pCur->rowid;
    return SQLITE_OK;
}

static const sqlite3_module gufi_vtModule = {
    0,                         /* iVersion */
    0,                         /* xCreate */
    0,                         /* xConnect */
    gufi_vtBestIndex,          /* xBestIndex */
    0,                         /* xDisconnect */
    0,                         /* xDestroy */
    gufi_vtOpen,               /* xOpen - open a cursor */
    gufi_vtClose,              /* xClose - close a cursor */
    gufi_vtFilter,             /* xFilter - configure scan constraints */
    gufi_vtNext,               /* xNext - advance a cursor */
    gufi_vtEof,                /* xEof - check for end of scan */
    gufi_vtColumn,             /* xColumn - read data */
    gufi_vtRowid,              /* xRowid - read data */
    0,                         /* xUpdate */
    0,                         /* xBegin */
    0,                         /* xSync */
    0,                         /* xCommit */
    0,                         /* xRollback */
    0,                         /* xFindFunction */
    0,                         /* xRename */
    0,                         /* xSavepoint */
    0,                         /* xRelease */
    0,                         /* xRollbackTo */
    0,                         /* xShadowName */
    0                          /* xIntegrity */
};

#define create_module(module_name, create, connect)                          \
    {                                                                        \
        static sqlite3_module module;                                        \
        memcpy(&module, &gufi_vtModule, sizeof(gufi_vtModule));              \
        module.xCreate = create;                                             \
        module.xConnect = connect;                                           \
        module.xDisconnect = gufi_vtDisconnect;                              \
        module.xDestroy = gufi_vtDisconnect;                                 \
        const int rc = sqlite3_create_module(db, module_name, &module, 0);   \
        if (rc != SQLITE_OK) {                                               \
            return rc;                                                       \
        }                                                                    \
    }

/* no underscore between gufi and vt for entry point */
#ifdef _WIN32
__declspec(dllexport)
#endif
int sqlite3_gufivt_init(
    sqlite3 *db,
    char **pzErrMsg,
    const sqlite3_api_routines *pApi) {
    (void) pzErrMsg;

    SQLITE_EXTENSION_INIT2(pApi);

    SQLITE_API_ROUTINES = pApi;

    sqlite3_pcre2_init(db, pzErrMsg, pApi);
    augment_db(db, pApi);

    /* fixed schemas - SELECT directly from these */
    create_module("gufi_vt_treesummary",   NULL,                gufi_vt_TConnect);
    create_module("gufi_vt_summary",       NULL,                gufi_vt_SConnect);
    create_module("gufi_vt_entries",       NULL,                gufi_vt_EConnect);
    create_module("gufi_vt_pentries",      NULL,                gufi_vt_PConnect);
    create_module("gufi_vt_vrsummary",     NULL,                gufi_vt_VRSConnect);
    create_module("gufi_vt_vrpentries",    NULL,                gufi_vt_VRPConnect);

    /* dynamic schema - requires CREATE VIRTUAL TABLE */
    create_module("gufi_vt",               gufi_vtpu_xCreate,   gufi_vtpu_xConnect);

    return SQLITE_OK;
}
