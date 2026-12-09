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



#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* getopt_long(3) + optional arguments */
#endif

#include <errno.h>
#include <inttypes.h>
#include <pwd.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "bf.h"
#include "config.h"
#include "external_attach.h"
#include "external_copy.h"
#include "internal_copy.h"
#include "utils.h"

#define XSTR(x) #x
#define STR(x) XSTR(x)

#ifdef __CYGWIN__
__declspec(dllimport)
#endif
extern char *optarg;
#ifdef __CYGWIN__
__declspec(dllimport)
#endif
extern int optind, opterr, optopt;

const char fielddelim = '\x1E';     /* ASCII Record Separator */
const char linesep = '\n';

static const char DEFAULT_SWAP_PREFIX[] = "";

struct input *input_init(struct input *in) {
    sqlite3_initialize(); /* explicitly initialize here, in a fuction that is run serially once in main */
    if (in) {
        memset(in, 0, sizeof(*in));
        in->nobody.uid              = 65534;
        in->nobody.gid              = 65534;
        struct passwd *passwd       = getpwnam("nobody");
        if (passwd) {
            in->nobody.uid          = passwd->pw_uid;
            in->nobody.gid          = passwd->pw_gid;
        }
        in->delim                   = fielddelim;
        in->newline                 = linesep;
        in->maxthreads              = 1;                      /* don't default to zero threads */
        in->dir_match.uid           = geteuid();              /* always successful */
        in->dir_match.gid           = getegid();              /* always successful */
        in->process_sql             = RUN_ON_ROW;
        in->suspect.time            = time(NULL);             /* time_set is still 0 */
        in->max_subtrees            = 1;
        in->max_level               = -1;                     /* default to all the way down */
        in->index_entries           = 1;                      /* include file entries by default */
        sll_init(&in->sql_format.tsum);
        sll_init(&in->sql_format.sum);
        sll_init(&in->sql_format.ent);
        in->output                  = STDOUT;
        in->output_buffer_size      = 4096;
        in->open_flags              = SQLITE_OPEN_READONLY;   /* default to read-only opens */
        in->rollup.delete_below     = -1;
        in->rollup.attach_flag      = SQLITE_OPEN_READONLY;
        in->skip                    = trie_alloc();

        /* always skip . and .. */
        trie_insert(in->skip, ".",  1, NULL, NULL);
        trie_insert(in->skip, "..", 2, NULL, NULL);

        sll_init(&in->external_attach.setup);
        sll_init(&in->external_copy.setup);
        sll_init(&in->internal_copy.setup);

        in->swap_prefix.data = (char *) DEFAULT_SWAP_PREFIX;
        in->swap_prefix.len  = 0;
        in->swap_prefix.free = NULL;
    }

    return in;
}

void input_fini(struct input *in) {
    if (in) {
        sll_destroy(&in->sql_format.ent,  free);
        sll_destroy(&in->sql_format.sum,  free);
        sll_destroy(&in->sql_format.tsum, free);
        free(in->types.agg);
        free(in->types.ent);
        free(in->types.sum);
        free(in->types.tsum);
        sll_destroy(&in->internal_copy.setup,   free);
        sll_destroy(&in->external_copy.setup,   ecs_free);
        sll_destroy(&in->external_attach.setup, free);
        trie_free(in->skip);
        plugins_destroy(&in->plugins);
    }
    sqlite3_shutdown();
}

/*
 * create a trie of directory names to skip from a file
 *
 * not static to allow for testing
 */
ssize_t setup_directory_skip(trie_t *skip, const char *filename) {
    if (!skip || !filename) {
        return -1;
    }

    /* add user defined directory names to skip */
    FILE *skipfile = secure_fopen(filename, "r", 0);
    if (!skipfile) {
        fprintf(stderr, "Error: Cannot open skip file \"%s\"\n", filename);
        return -1;
    }

    ssize_t count = 0;

    char *line = NULL;
    size_t n = 0;
    ssize_t len = 0;
    while ((len = getline(&line, &n, skipfile)) > -1) {
        len = trailing_non_match_index(line, len, "\r\n", 2);
        if (len == 0) {
            continue;
        }

        if (!trie_search(skip, line, len, NULL)) {
            trie_insert(skip, line, len, NULL, NULL);
            count++;
        }
    }
    free(line);

    /* ignore read errors - use what was read */

    fclose(skipfile);

    return count;
}

void print_help(const char* prog_name,
                const struct option* options,
                const char* positional_args_help_str) {
    /* Not checking arguments */

    printf("usage: %s [options] %s\n", prog_name, positional_args_help_str);
    printf("options:\n");

    while (options && options->name != NULL) {
        switch (options->val) {
            case FLAG_HELP_SHORT:                        printf("  -h, --help                        help"); break;
            case FLAG_DEBUG_SHORT:                       printf("  -H, --debug                       show assigned input values (debugging)"); break;
            case FLAG_VERSION_SHORT:                     printf("  -v, --version                     version"); break;
            case FLAG_PRINTDIR_SHORT:                    printf("  -P                                print directories as they are encountered"); break;
            case FLAG_DIR_MATCH_UID_SHORT:               printf("  --dir-match-uid[=uid]             only traverse directories that are owned by uid (optional; default: euid)"); break;
            case FLAG_DIR_MATCH_GID_SHORT:               printf("  --dir-match-gid[=gid]             only traverse directories that are owned by gid (optional; default: egid)"); break;
            case FLAG_PROCESS_SQL_SHORT:                 printf("  -a <0|1|2>                        0 - if returned row, run next SQL, else stop (continue descent) (default)\n"
                                                            "                                    1 - skip T, run S and E whether or not a row was returned (old -a)\n"
                                                            "                                    2 - run T, S, and E whether or not a row was returned"); break;
            case FLAG_THREADS_SHORT:                     printf("  -n, --threads <n>                 number of threads"); break;
            case FLAG_DELIM_SHORT:                       printf("  -d, --delim <c>                   delimiter (one char)  [use 'x' for 0x%02X]", (unsigned int) fielddelim); break;
            case FLAG_OUTPUT_FILE_SHORT:                 printf("  -o, --output-file <out_fname>     output file (one-per-thread, with thread-id suffix)"); break;
            case FLAG_OUTPUT_DB_SHORT:                   printf("  -O, --output-db <out_DB>          output DB"); break;
            case FLAG_SQL_INIT_SHORT:                    printf("  -I <SQL_init>                     SQL init"); break;
            case FLAG_SQL_TSUM_SHORT:                    printf("  -T <SQL_tsum>                     SQL for tree-summary table"); break;
            case FLAG_SQL_SUM_SHORT:                     printf("  -S <SQL_sum>                      SQL for summary table"); break;
            case FLAG_SQL_ENT_SHORT:                     printf("  -E <SQL_ent>                      SQL for entries table"); break;
            case FLAG_SQL_INTERM_SHORT:                  printf("  -J <SQL_interm>                   SQL for intermediate results"); break;
            case FLAG_SQL_CREATE_AGG_SHORT:              printf("  -K <create aggregate>             SQL to create the final aggregation table"); break;
            case FLAG_SQL_AGG_SHORT:                     printf("  -G <SQL_aggregate>                SQL for aggregated results"); break;
            case FLAG_SQL_FIN_SHORT:                     printf("  -F <SQL_fin>                      SQL cleanup"); break;
            case FLAG_READ_WRITE_SHORT:                  printf("  -w, --read-write                  open the database files in read-write mode instead of read only mode"); break;
            case FLAG_PATH_SHORT:                        printf("  -p, --path <path>                 Source path prefix for %%s in SQL"); break;
            case FLAG_FILTER_TYPE_SHORT:                 printf("  -t, --filter-type <filter_type>   one or more types to keep ('f', 'd', 'l')"); break;
            case FLAG_FORCE_SHORT:                       printf("  -f, --force                       non-existent paths do not cause errors to be returned"); break;

            /* no typable short flags */

            case FLAG_MIN_LEVEL_SHORT:                   printf("      --min-level <n>               minimum level to go down"); break;
            case FLAG_MAX_LEVEL_SHORT:                   printf("      --max-level <n>               maximum level to go down"); break;
            case FLAG_PRINT_TLV_SHORT:                   printf("      --print-tlv                   prefix row with 1 int column count and each column with 1 octet type and 1 size_t length"); break;
            case FLAG_SETUP_RES_COL_TYPES_SHORT:         printf("      --setup-res-col-types <SQL>   SQL statement(s) for setting up temporary environment to make namespaces/tables/columns available for getting result column types when calling --print-tlv"); break;
            case FLAG_KEEP_MATIME_SHORT:                 printf("      --keep-matime                 Keep mtime and atime same on the database files"); break;
            case FLAG_SKIP_FILE_SHORT:                   printf("      --skip-file <filename>        file containing directory names to skip"); break;
            case FLAG_DRY_RUN_SHORT:                     printf("      --dry-run                     Dry run"); break;
            case FLAG_NO_ENTRIES_SHORT:                  printf("      --no-entries                  do not index file entries"); break;
            case FLAG_PLUGIN_SHORT:                      printf("      --plugin <entrypoint>:<path>  plugin library for modifying tree processing"); break;
            case FLAG_PATH_LIST_SHORT:                   printf("      --path-list <filename>        File containing paths at single level to walk (not including starting path). If --min-level > 0, prepend each line of the file with the index path."); break;
            case FLAG_FORMAT_SHORT:                      printf("      --format <FORMAT>             use the specified FORMAT instead of the default; output a newline after each use of FORMAT"); break;
            case FLAG_TERSE_SHORT:                       printf("      --terse                       print the information in terse form"); break; /* output from stat --help */
            case FLAG_DONT_REPROCESS_SHORT:              printf("      --dont-reprocess              if a directory was previously processed, skip descending the subtree"); break;
            case FLAG_NEWLINE_SHORT:                     printf("      --newline <c>                 character used to separate lines (default: '\\n') [use 0 for NULL character]"); break;
            case FLAG_SUPPRESS_NEWLINE_SHORT:            printf("      --suppress-newline            do not print the line separator"); break;
            case FLAG_NO_PRINT_ERRNO_SHORT:              printf("      --no-print-errno <int>        one errno value (e.g. 2 for ENOENT; range: [1, 255]) to not print errors for when encounted. Use multiple times to hide multiple error message types"); break;
            case FLAG_NO_PRINT_SQL_ON_ERR_SHORT:         printf("      --no-print-sql-on-err         do not print SQL with error messages"); break;
            case FLAG_OLD_TRACE_FORMAT_SHORT:            printf("      --old-trace-format            read old format traces"); break;
            case FLAG_USE_EXACT_PATH_SHORT:              printf("      --use-exact-path              create the index under the exact source path that was passed in instead of just the basename"); break;
            case FLAG_SKIP_INDEX_PARENT_SHORT:           printf("      --skip-index-parent           skip the destination directory's db.db"); break;
            case FLAG_GLOBAL_DB_SHORT:                   printf("      --global-db <Create SQL>\n"
                                                                "                  <Insert SQL>      SQL to set up global table(s) that will be accessible at all times. ATTACH-ed with 'global' namespace"); break;

            /* memory usage flags */
            case FLAG_OUTPUT_BUFFER_SIZE_SHORT:          printf("      --output-buffer-size <bytes>  size of each thread's output buffer in bytes"); break;
            case FLAG_TARGET_MEMORY_SHORT:               printf("      --target-memory <bytes>       target memory utilization (soft limit)"); break;
            case FLAG_SUBDIR_LIMIT_SHORT:                printf("      --subdir-limit <count>        Number of subdirectories allowed to be enqueued for parallel processing. Any remainders will be processed serially"); break;
            case FLAG_COMPRESS_SHORT:                    printf("      --compress                    compress work items"); break;
            case FLAG_SWAP_PREFIX_SHORT:                 printf("      --swap-prefix <path>          File name prefix for swap files"); break;

            /* xattr flags */
            case FLAG_XATTRS_SHORT:                      options++; continue;
            case FLAG_INDEX_XATTRS_SHORT:                printf("  -x, --index-xattrs                index xattrs"); break;
            case FLAG_QUERY_XATTRS_SHORT:                printf("  -x, --query-xattrs                query xattrs"); break;
            case FLAG_SET_XATTRS_SHORT:                  printf("  -x, --set-xattrs                  set xattrs"); break;

            /* gufi_incremental_update flags */
            case FLAG_SUSPECT_FILE_SHORT:                printf("      --suspect-file <path>         suspect input file"); break;
            case FLAG_SUSPECT_METHOD_SHORT:              printf("      --suspect-method <0|1|3>      suspect method (0 no suspects, 1 suspect file_dfl, 3 suspect stat_dfl)"); break;
            case FLAG_SUSPECT_TIME_SHORT:                printf("      --suspect-time <s>            time in seconds since epoch for suspect comparison"); break;
            case FLAG_SUSPECT_STAT_SHORT:                printf("      --suspect-stat                if an entry is suspect, stat it to get timestamps to compare against suspecttime"); break;
            case FLAG_MAX_SUBTREES_SHORT:                printf("      --max-subtrees <count>        maximum number of subtrees to process in parallel (control maximum number of file descriptors used)"); break;
            case FLAG_KEEP_ARTIFACTS_SHORT:              printf("      --keep-artifacts <path>       place artifacts here so they are not automatically deleted (provided path must already exist)"); break;
            case FLAG_PROCESS_SUBTREES_SHORT:            printf("      --process-subtrees            try to find and operate on subtrees instead of operating on the entire tree at once"); break;

            /* gufi_rollup flags */
            case FLAG_ROLLUP_LIMIT_SHORT:                printf("      --limit <count>               Highest number of files/links in a directory allowed to be rolled up"); break;
            case FLAG_ROLLUP_DELETE_BELOW_SHORT:         printf("      --delete-below <level>        Delete rollup data under (not including) this level"); break;

            /* external database flags */
            case FLAG_EXTERNAL_ATTACH_VALIDATE_SHORT:    printf("  -q, --external-attach-validate    check that external databases are valid before tracking during indexing"); break;
            case FLAG_EXTERNAL_ATTACH_SHORT:             printf("  -Q, --external-attach \n"
                                                                "        <basename>\n"
                                                                "        <table>\n"
                                                                "        <template>.<table>\n"
                                                                "        <view>                      External database file basename, per-attach table name, template + table name, and the resultant view"); break;
            case FLAG_EXTERNAL_COPY_SHORT:               printf("      --external-copy \n"
                                                                "        <basename pattern>\n"
                                                                "        <SQL>                       Copy data from external databases in current directory into an in-memory table created in -I"); break;
            case FLAG_INTERNAL_COPY_SHORT:               printf("      --internal-copy\n"
                                                                "         <Test SQL>\n"
                                                                "         <Copy SQL>\n"
                                                                "         Test SQL should return at least one row in order to indicate that the Copy SQL should be run. Results from Test SQL are not printed"); break;

            default:                                     printf("print_help(): unrecognized option '%c'", (char)options->val); break;
        }
        options++;
        printf("\n");
    }
    printf("\n");
}

/* DEBUGGING */
void show_input(struct input* in, int retval) {
    printf("in.printed_version          = %d\n",            in->printed_version);
    printf("in.printdir                 = %d\n",            in->printdir);
    printf("in.buildindex               = %d\n",            in->buildindex);
    printf("in.maxthreads               = %zu\n",           in->maxthreads);
    printf("in.delim                    = '%c'\n",          in->delim);
    printf("in.dir_match_owner.on       = %d\n",            (int) in->dir_match.on);
    printf("in.dir_match_owner.uid      = %" STAT_uid "\n", in->dir_match.uid);
    printf("in.dir_match_owner.gid      = %" STAT_gid "\n", in->dir_match.gid);
    printf("in.process_sql              = %d\n",            (int) in->process_sql);
    printf("in.nobody.uid               = %" STAT_uid "\n", in->nobody.uid);
    printf("in.nobody.gid               = %" STAT_gid "\n", in->nobody.gid);
    printf("in.sql.setup_res_col_types  = '%s'\n",          in->sql.setup_res_col_types.data);
    printf("in.sql.init                 = '%s'\n",          in->sql.init.data);
    printf("in.sql.tsum                 = '%s'\n",          in->sql.tsum.data);
    printf("in.sql.sum                  = '%s'\n",          in->sql.sum.data);
    printf("in.sql.ent                  = '%s'\n",          in->sql.ent.data);
    printf("in.sql.intermediate         = '%s'\n",          in->sql.intermediate.data);
    printf("in.sql.init_agg             = '%s'\n",          in->sql.init_agg.data);
    printf("in.sql.agg                  = '%s'\n",          in->sql.agg.data);
    printf("in.sql.fin                  = '%s'\n",          in->sql.fin.data);
    printf("in.open_flags               = %d\n",            in->open_flags);
    printf("in.source_prefix            = '%s'\n",          in->source_prefix.data);
    printf("in.filter_types             = %d\n",            in->filter_types);
    printf("in.force                    = %d\n",            in->force);

    /* no typable short flags */

    printf("in.min_level                = %zu\n",           in->min_level);
    printf("in.max_level                = %zu\n",           in->max_level);
    printf("in.types.prefix             = %d\n",            in->types.print_tlv);
    printf("in.keep_matime              = %d\n",            in->keep_matime);
    printf("in.skip_count               = %zu\n",           in->skip_count);
    printf("in.dry_run                  = %d\n",            in->dry_run);

    for (size_t i = 0; i < in->plugins.count; i++) {
        printf("in.plugins[%zu]               = '%s'\n",    i, in->plugins.plugins[i]->filename);
    }

    printf("in.path_list                = '%s'\n",          in->path_list.data);
    printf("in.format_set               = %d\n",            in->format_set);
    printf("in.format                   = '%s'\n",          in->format.data);
    printf("in.terse                    = %d\n",            in->terse);
    printf("in.dont_reprocess           = %d\n",            in->dont_reprocess);
    printf("in.newline                  = '%c'\n",          in->newline);
    printf("in.suppress_newline         = %d\n",            in->suppress_newline);
    printf("in.no_print_errno           = %08" PRIu64
                                         "%08" PRIu64
                                         "%08" PRIu64
                                         "%08" PRIu64
                                         "\n",
                                                            in->no_print_errno[3],
                                                            in->no_print_errno[2],
                                                            in->no_print_errno[1],
                                                            in->no_print_errno[0]);
    printf("in.no_print_sql_on_err      = %d\n",            in->no_print_sql_on_err);
    printf("in.old_trace_format         = %d\n",            in->old_trace_format);
    printf("in.use_exact_path           = %d\n",            in->use_exact_path);
    printf("in.global_db.create         = '%s'\n",          in->global_db.create.data);
    printf("in.global_db.insert         = '%s'\n",          in->global_db.insert.data);

    /* memory usage flags */

    printf("in.output_buffer_size       = %zu\n",           in->output_buffer_size);
    printf("in.target_memory            = %" PRIu64 "\n",   in->target_memory);
    printf("in.subdir_limit             = %zu\n",           in->subdir_limit);
    printf("in.compress                 = %d\n",            in->compress);
    printf("in.swap_prefix              = '%s'\n",          in->swap_prefix.data);

    /* xattr flags */

    printf("in.process_xattrs           = %d\n",            in->process_xattrs);

    /* gufi_incremental_update flags */

    printf("in.suspect.filename         = '%s'\n",          in->suspect.filename.data);
    printf("in.suspect.method           = %d\n",            in->suspect.method);
    printf("in.suspect.time             = %d\n",            in->suspect.time);
    printf("in.suspect.stat             = %d\n",            in->suspect.stat);
    printf("in.max_subtrees             = %zu\n",           in->max_subtrees);
    printf("in.artifacts.dir            = '%s'\n",          in->artifacts.dir.data);

    /* gufi_rollup flags */

    printf("in.rollup.entries_limit     = %zu\n",           in->rollup.entries_limit);
    printf("in.rollup.delete_below      = %zu\n",           in->rollup.delete_below);
    printf("in.rollup.attach_flag       = %d\n",            in->rollup.attach_flag);

    /* external database flags */

    printf("in.external_attach.validate = %d\n",            in->external_attach.validate);
    size_t i = 0;
    sll_loop(&in->external_attach.setup, node) {
        eas_t *eas = (eas_t *) sll_node_data(node);
        printf("in.external_attach.setup[%zu] = ('%s', '%s', '%s', '%s')\n",
               i++, eas->basename.data, eas->table.data, eas->template_table.data, eas->view.data);
    }
    printf("\n");

    sll_loop(&in->external_copy.setup, node) {
        ecs_t *ecs = (ecs_t *) sll_node_data(node);
        printf("in.external_copy.setup[%zu]   = ('%s', '%s')\n",
               i++, ecs->basename_pattern.data, ecs->sql.data);
    }
    printf("\n");

    sll_loop(&in->internal_copy.setup, node) {
        ics_t *ics = (ics_t *) sll_node_data(node);
        printf("in.internal_copy.setup[%zu]   = ('%s', '%s')\n",
               i++, ics->test.data, ics->copy.data);
    }
    printf("\n");

    printf("retval                      = %d\n",            retval);
    printf("\n");
}

char *build_getopt_str(const struct option *options) {
    size_t len = 1; /* null terminator */

    for (const struct option *opt = options; opt->name != NULL; opt++) {
        if ((opt->val >= '0') && (opt->val <= 'z')) {
            len++;
            if (opt->has_arg == required_argument) {
                len++;
            }
            else if (opt->has_arg == optional_argument) {
                len += 2;
            }
        }
    }

    char *getopt_str = calloc(len, sizeof(char));

    char *ptr = getopt_str;
    for (const struct option *opt = options; opt->name != NULL; opt++) {
        if ((opt->val >= '0') && (opt->val <= 'z')) {
            *ptr++ = (char) opt->val;
            if (opt->has_arg == required_argument) {
                *ptr++ = ':';
            }
            else if (opt->has_arg == optional_argument) {
                *ptr++ = ':';
                *ptr++ = ':';
            }
        }
    }
    *ptr = '\0';
    return getopt_str;
}

/*
 * process command-line options
 *
 * <positional_args_help_str> is a string like "input_dir to_dir"
 *    which is placed after "[options]" in the output produced for the '-h'
 *    option.  In other words, you end up with a picture of the
 *    command-line, for the help text.
 *
 * Do not call this function multiple times without calling
 *    input_fini between calls.
 *
 * return: -1 for error.  Otherwise, we return the index of the first
 *    positional argument in <argv>.  This allows the caller to do a custom
 *    parse of the remaining arguments as required (positional) args.
 *
 */
int parse_cmd_line(int                  argc,
                   char*                argv[],
                   const struct option* options,
                   int                  n_positional,
                   const char*          positional_args_help_str,
                   struct input*        in) {
    input_init(in);

    /* list of plugins strings to be converted to array of plugin instances */
    sll_t plugins;
    sll_init(&plugins);

    char *getopt_str = build_getopt_str(options);

    int show          = 0;
    int retval        = 0;
    int bad_skipfile  = 0;
    int ch = 0;
    setenv("POSIXLY_CORRECT", "1", 1); /* don't check errors? */
    optind = 0;                        /* man 3 getopt_long */
    while ((ch = getopt_long(argc, argv, getopt_str, options, NULL)) != -1) {
        switch (ch) {

            case FLAG_HELP_SHORT:               /* help */
                print_help(argv[0], options, positional_args_help_str);
                in->helped = 1;
                retval = -2;
                break;

            case FLAG_DEBUG_SHORT:               /* show parsed inputs */
                show = 1;
                retval = -2;
                break;

            case FLAG_VERSION_SHORT:
                printf(STR(GUFI_VERSION) "\n");
                in->printed_version = 1;
                break;

            case FLAG_PRINTDIR_SHORT:               /* print dirs? */
                in->printdir = 1;
                break;

            case FLAG_PROCESS_SQL_SHORT:
                {
                    int a = -1;
                    INSTALL_INT(&a, optarg, 0, 2, "-a", &retval);
                    in->process_sql = a;
                }
                break;

            case FLAG_THREADS_SHORT:
                INSTALL_SIZE(&in->maxthreads, optarg, 1, (size_t) -1, "-n/--" FLAG_THREADS_LONG, &retval);
                break;

            case FLAG_DELIM_SHORT:
                if (optarg[0] == 'x') {
                    in->delim = fielddelim;
                }
                else {
                    in->delim = optarg[0];
                }
                break;

            case FLAG_OUTPUT_FILE_SHORT:
                in->output = OUTFILE;
                INSTALL_STR(&in->outname, optarg);
                break;

            case FLAG_OUTPUT_DB_SHORT:
                in->output = OUTDB;
                INSTALL_STR(&in->outname, optarg);
                break;

            case FLAG_SQL_INIT_SHORT:               /* SQL initializations */
                INSTALL_STR(&in->sql.init, optarg);
                break;

            case FLAG_SQL_TSUM_SHORT:               /* SQL for tree-summary */
                INSTALL_STR(&in->sql.tsum, optarg);
                break;

            case FLAG_SQL_SUM_SHORT:               /* SQL for summary */
                INSTALL_STR(&in->sql.sum, optarg);
                break;

            case FLAG_SQL_ENT_SHORT:               /* SQL for entries */
                INSTALL_STR(&in->sql.ent, optarg);
                break;

            case FLAG_SQL_INTERM_SHORT:
                INSTALL_STR(&in->sql.intermediate, optarg);
                break;

            case FLAG_SQL_CREATE_AGG_SHORT:
                INSTALL_STR(&in->sql.init_agg, optarg);
                break;

            case FLAG_SQL_AGG_SHORT:
                INSTALL_STR(&in->sql.agg, optarg);
                break;

            case FLAG_SQL_FIN_SHORT:               /* SQL clean-up */
                INSTALL_STR(&in->sql.fin, optarg);
                break;

            case FLAG_READ_WRITE_SHORT:
                in->open_flags = SQLITE_OPEN_READWRITE;
                break;

            case FLAG_PATH_SHORT:
                INSTALL_STR(&in->source_prefix, optarg);
                break;

            case FLAG_FILTER_TYPE_SHORT:
                while (*optarg) {
                    switch (*optarg) {
                        case 'f':
                            in->filter_types |= FILTER_TYPE_FILE;
                            break;
                        case 'd':
                            in->filter_types |= FILTER_TYPE_DIR;
                            break;
                        case 'l':
                            in->filter_types |= FILTER_TYPE_LINK;
                            break;
                        default:
                            fprintf(stderr, "%c is not a valid option\n", *optarg);
                            retval = -1;
                            break;
                    }
                    ++optarg;
                }
                break;

            case FLAG_FORCE_SHORT:
                in->force = 1;
                break;

            /* no typable short flags */

            case FLAG_MIN_LEVEL_SHORT:
                INSTALL_SIZE(&in->min_level, optarg, (size_t) 0, (size_t) -1, "--min-level", &retval);
                break;

            case FLAG_MAX_LEVEL_SHORT:
                INSTALL_SIZE(&in->max_level, optarg, (size_t) 0, (size_t) -1, "--max-level", &retval);
                break;

            case FLAG_PRINT_TLV_SHORT:
                in->types.print_tlv = 1;
                break;

            case FLAG_SETUP_RES_COL_TYPES_SHORT:
                INSTALL_STR(&in->sql.setup_res_col_types, optarg);
                break;

            case FLAG_KEEP_MATIME_SHORT:
                in->keep_matime = 1;
                break;

            case FLAG_SKIP_FILE_SHORT:
                {
                    str_t skipfile;
                    INSTALL_STR(&skipfile, optarg);
                    const ssize_t added = setup_directory_skip(in->skip, skipfile.data);
                    if (added < 0) {
                        retval = -1;
                        bad_skipfile = 1;
                        /* cannot return here - expected behavior is to parse remaining options first */
                    }
                    else {
                        in->skip_count += added;
                    }
                }
                break;

            case FLAG_DRY_RUN_SHORT:
                in->dry_run = 1;
                break;

            case FLAG_NO_ENTRIES_SHORT:
                in->index_entries = 0;
                break;

            case FLAG_PLUGIN_SHORT:
                sll_push_back(&plugins, optarg);
                break;

            case FLAG_PATH_LIST_SHORT:
                INSTALL_STR(&in->path_list, optarg);
                break;

            case FLAG_FORMAT_SHORT:
                INSTALL_STR(&in->format, optarg);
                in->format_set = 1;
                break;

            case FLAG_TERSE_SHORT:
                in->terse = 1;
                break;

            case FLAG_DONT_REPROCESS_SHORT:
                in->dont_reprocess = 1;
                break;

            case FLAG_NEWLINE_SHORT:
                if (optarg[0] == '0') {
                    in->newline = '\0';
                }
                else {
                    in->newline = optarg[0];
                }
                break;

            case FLAG_SUPPRESS_NEWLINE_SHORT:
                in->suppress_newline = 1;
                break;

            case FLAG_DIR_MATCH_UID_SHORT:
                in->dir_match.on |= DIR_MATCH_UID;
                if (optarg) {
                    INSTALL_UID(&in->dir_match.uid, optarg, (uid_t) 0, (uid_t) -1,
                                "--" FLAG_DIR_MATCH_UID_LONG, &retval);
                }
                break;

            case FLAG_DIR_MATCH_GID_SHORT:
                in->dir_match.on |= DIR_MATCH_GID;
                if (optarg) {
                    INSTALL_GID(&in->dir_match.gid, optarg, (uid_t) 0, (uid_t) -1,
                                "--" FLAG_DIR_MATCH_GID_LONG, &retval);
                }
                break;

            case FLAG_NO_PRINT_ERRNO_SHORT:
                {
                    int err = 0;
                    INSTALL_INT(&err, optarg, 1, 255, "--no-print-errno", &retval);
                    if ((0 < err) && (err < 256)) { /* just in case retval was set somewhere else */
                        set_no_print_errno(in->no_print_errno, err);
                    }
                }
                break;

            case FLAG_NO_PRINT_SQL_ON_ERR_SHORT:
                in->no_print_sql_on_err = 1;
                break;

            case FLAG_OLD_TRACE_FORMAT_SHORT:
                in->old_trace_format = 1;
                break;

            case FLAG_USE_EXACT_PATH_SHORT:
                in->use_exact_path = 1;
                break;

            case FLAG_SKIP_INDEX_PARENT_SHORT:
                in->skip_index_parent = 1;
                break;

            case FLAG_GLOBAL_DB_SHORT:
                if ((argc - optind) > 0) {
                    INSTALL_STR(&in->global_db.create, optarg);

                    optarg = argv[optind];
                    INSTALL_STR(&in->global_db.insert, optarg);

                    optarg = argv[++optind];
                }
                else {
                    retval = -1;
                }
                break;

            /* memory usage flags */

            case FLAG_OUTPUT_BUFFER_SIZE_SHORT:
                INSTALL_SIZE(&in->output_buffer_size, optarg, (size_t) 0, (size_t) -1,
                             "--" FLAG_OUTPUT_BUFFER_SIZE_LONG, &retval);
                break;

            case FLAG_TARGET_MEMORY_SHORT:
                INSTALL_UINT64(&in->target_memory, optarg, (uint64_t) 0, (uint64_t) -1,
                               "--" FLAG_TARGET_MEMORY_LONG, &retval);
                break;

            case FLAG_SUBDIR_LIMIT_SHORT:
                INSTALL_SIZE(&in->subdir_limit, optarg, (size_t) 0, (size_t) -1,
                             "--" FLAG_SUBDIR_LIMIT_LONG, &retval);
                break;

            case FLAG_COMPRESS_SHORT:
                in->compress = 1;
                break;

            case FLAG_SWAP_PREFIX_SHORT:
                INSTALL_STR(&in->swap_prefix, optarg);
                break;

            /* xattr flags */

            case FLAG_XATTRS_SHORT:
            case FLAG_INDEX_XATTRS_SHORT:
            case FLAG_QUERY_XATTRS_SHORT:
            case FLAG_SET_XATTRS_SHORT:
                in->process_xattrs = 1; /* all xattr flags point to the same variable */
                break;

            /* gufi_incremental_update flags */

            case FLAG_SUSPECT_FILE_SHORT:
                INSTALL_STR(&in->suspect.filename, optarg);
                break;

            case FLAG_SUSPECT_METHOD_SHORT:
                INSTALL_INT(&in->suspect.method, optarg, 0, 3,
                            "--" FLAG_SUSPECT_METHOD_LONG, &retval);
                break;

            case FLAG_SUSPECT_TIME_SHORT:
                INSTALL_INT(&in->suspect.time, optarg, 0, 2147483646,
                            "--" FLAG_SUSPECT_TIME_LONG, &retval);
                break;

            case FLAG_SUSPECT_STAT_SHORT:
                in->suspect.stat = 1;
                break;

            case FLAG_MAX_SUBTREES_SHORT:
                INSTALL_SIZE(&in->max_subtrees, optarg, 1, (size_t) -1,
                             "--" FLAG_MAX_SUBTREES_LONG, &retval);
                break;

            case FLAG_KEEP_ARTIFACTS_SHORT:
                INSTALL_STR(&in->artifacts.dir, optarg);
                in->artifacts.keep = 1;
                break;

            case FLAG_PROCESS_SUBTREES_SHORT:
                in->process_subtrees = 1;
                break;

            /* gufi_rollup flags */

            case FLAG_ROLLUP_LIMIT_SHORT:
                INSTALL_SIZE(&in->rollup.entries_limit, optarg, (size_t) 0, (size_t) -1,
                             "--" FLAG_ROLLUP_LIMIT_LONG, &retval);
                break;

            case FLAG_ROLLUP_DELETE_BELOW_SHORT:
                INSTALL_SIZE(&in->rollup.delete_below, optarg, (size_t) 0, (size_t) -1,
                             "--" FLAG_ROLLUP_DELETE_BELOW_LONG, &retval);
                in->rollup.attach_flag = SQLITE_OPEN_READWRITE;
                break;

            /* external database flags */

            case FLAG_EXTERNAL_ATTACH_VALIDATE_SHORT:
                in->external_attach.validate = 1;
                break;

            case FLAG_EXTERNAL_ATTACH_SHORT:
                if ((argc - optind) > 2) {
                    eas_t *eas = calloc(1, sizeof(*eas));

                    INSTALL_STR(&eas->basename, optarg);

                    optarg = argv[optind];
                    INSTALL_STR(&eas->table, optarg);

                    optarg = argv[++optind];
                    INSTALL_STR(&eas->template_table, optarg);

                    optarg = argv[++optind];
                    INSTALL_STR(&eas->view, optarg);

                    ++optind;

                    sll_push_back(&in->external_attach.setup, eas);
                }
                else {
                    retval = -1;
                }
                break;

            case FLAG_EXTERNAL_COPY_SHORT:
                if ((argc - optind) > 0) {
                    ecs_t *ecs = calloc(1, sizeof(*ecs));

                    INSTALL_STR(&ecs->basename_pattern, optarg);

                    optarg = argv[optind];
                    INSTALL_STR(&ecs->sql, optarg);

                    ++optind;

                    if (ecs_compile(ecs) == 0) {
                        sll_push_back(&in->external_copy.setup, ecs);
                    }
                    else {
                        retval = -1;
                        free(ecs);
                    }
                }
                else {
                    retval = -1;
                }
                break;

            case FLAG_INTERNAL_COPY_SHORT:
                if ((argc - optind) > 0) {
                    ics_t *ics = calloc(1, sizeof(*ics));

                    INSTALL_STR(&ics->test, optarg);

                    optarg = argv[optind];
                    INSTALL_STR(&ics->copy, optarg);

                    ++optind;

                    sll_push_back(&in->internal_copy.setup, ics);
                }
                else {
                    retval = -1;
                }

                break;

            case '?':
                /* getopt_long prints an error message and returns '?' when there is a problem. */
                retval = -1;
                break;

            default:
                retval = -1;
                fprintf(stderr, "?? getopt returned character code 0%o ??\n", (unsigned int) ch);
        };
    }
    free(getopt_str);

    /* convert aggregated list of --plugin strings to a struct plugins */
    if (retval == 0) {
        retval = -(args_to_plugins(&plugins, &in->plugins, in->maxthreads) != sll_get_size(&plugins));
    }

    /* original list of plugin strings is no longer needed */
    sll_destroy(&plugins, NULL);

    /*
     * if there were no other errors,
     * make sure min_level <= max_level
     */
    if (retval == 0) {
        retval = -(in->min_level > in->max_level);
    }

    if (in->types.print_tlv) {
        if (in->output != STDOUT) {
            fprintf(stderr, "--print-tlv cannot be combined with -O or -o\n");
            retval = -1;
        }
    }

    in->pos.argc = argc - optind;
    in->pos.argv = &argv[optind];

    if (in->printed_version) {
        return -1;
    }

    /*
     * caller requires given number of positional args, after the options.
     * <optind> is the number of argv[] values that were recognized as options.
     * NOTE: caller may have custom options ovf their own, so returning a
     *       value > n_positional is okay (?)
     */
    if ((retval == -1)
        || ((argc - optind) < n_positional)) {
        if (!in->helped && !bad_skipfile) {
            print_help(argv[0], options, positional_args_help_str);
            in->helped = 1;
        }
        retval = -1;
    }

    /* DEBUGGING: */
    if (show) {
        show_input(in, retval);
    }

    return (retval ? retval : optind);
}

int INSTALL_STR(str_t *VAR, const char *SOURCE) {
    if (!SOURCE) {
        return -1;
    }
    VAR->data = (char *) (SOURCE);
    VAR->len = strlen(VAR->data);
    VAR->free = NULL;
    return 0;
}

#define INSTALL_NUMBER(name, type, fmt)                                        \
    void INSTALL_##name(type *dst, const char *argv,                           \
                       const type min, const type max,                         \
                       const char *arg_name, int *retval) {                    \
        if (sscanf(argv, fmt, dst) != 1) {                                     \
            fprintf(stderr, "could not parse %s with format %s\n", argv, fmt); \
            *retval = -1;                                                      \
        }                                                                      \
        if ((*dst < min) || (*dst > max)) {                                    \
            fprintf(stderr, "argument '%s' not in range [" fmt ", " fmt "]\n", \
                    arg_name, min, max);                                       \
            *retval = -1;                                                      \
        }                                                                      \
    }

INSTALL_NUMBER(INT, int, "%d")
INSTALL_NUMBER(SIZE, size_t, "%zu")
INSTALL_NUMBER(UINT64, uint64_t, "%" PRIu64)
INSTALL_NUMBER(UID, uid_t, "%" STAT_uid)
INSTALL_NUMBER(GID, gid_t, "%" STAT_gid)

/*
 * Returns size of a dynamically sized struct work_packed.
 *
 * Size of base struct plus size of stored name plus NUL terminator.
 */
size_t struct_work_size(struct work *w) {
    return sizeof(*w) + w->name_len + 1 + w->index_name_len + 1;
}

/*
 * Allocates a new struct work on the heap with enough room to
 * fit the given `basename` with an optional `prefix`.
 *
 * Initializes the following fields:
 *   - name
 *   - name_len
 *   - index_name
 *   - index_name_len
 *   - basename_len
 */
struct work *new_work_with_name(const char *prefix, const size_t prefix_len,
                                const char *basename, const size_t basename_len) {
    return new_work_with_index_name(prefix, prefix_len,
                                    basename, basename_len,
                                    prefix, prefix_len,
                                    basename, basename_len);
}

/*
 * Allocates a new struct work on the heap with enough room to
 * fit the given `basename` with an optional `prefix`.
 *
 * Initializes the following fields:
 *   - name
 *   - name_len
 *   - index_name
 *   - index_name_len
 *   - basename_len
 */
struct work *new_work_with_index_name(const char *prefix, const size_t prefix_len,
                                const char *basename, const size_t basename_len,
                                const char *index_prefix, const size_t index_prefix_len,
                                const char *index_basename, const size_t index_basename_len) {
    /* +1 for path separator */
    const size_t name_total = prefix_len ? prefix_len + 1 + basename_len : basename_len;
    const size_t index_name_total = index_prefix_len ? index_prefix_len + 1 + index_basename_len : index_basename_len;

    struct work *w = calloc(1, sizeof(*w) + name_total + 1 + index_name_total + 1);
    w->name = (char *) &w[1];
    w->index_name = w->name + name_total + 1;

    if (prefix_len == 0) {
        w->name_len = SNFORMAT_S(w->name, name_total + 1, 1,
                                 basename, basename_len);
    }
    else {
        w->name_len = SNFORMAT_S(w->name, name_total + 1, 3,
                                 prefix, prefix_len,
                                 "/", (size_t) 1,
                                 basename, basename_len);
    }

    if (index_prefix_len == 0) {
        w->index_name_len = SNFORMAT_S(w->index_name, index_name_total + 1, 1,
                                       index_basename, index_basename_len);
    } else {
        w->index_name_len = SNFORMAT_S(w->index_name, index_name_total + 1, 3,
                                       index_prefix, index_prefix_len,
                                       "/", (size_t) 1,
                                       index_basename, index_basename_len);
    }

    w->basename_len = basename_len;

    return w;
}
