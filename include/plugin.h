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

#ifndef PLUGIN_H
#define PLUGIN_H

#include <stddef.h>

#include <sqlite3.h>

#ifdef __cplusplus
extern "C" {
#endif

/* forward declarations */
struct input;
struct work;
struct entry_data;
struct sum;

typedef enum {
    PLUGIN_NONE  = 0,
    PLUGIN_INDEX = 1,
    PLUGIN_QUERY = 2,
} plugin_type;

typedef enum {
    /* Do not process this directory and do not descend into its subdirectories */
    PLUGIN_NO_PROCESS_NO_DESCEND_DIR = 0,
    /* Omit this directory from the index, but still allow traversal into subdirectories */
    PLUGIN_NO_PROCESS_DIR = 1,
    /* Process this directory and allow normal traversal */
    PLUGIN_PROCESS_DIR = 2,
} plugin_dir_action;

typedef enum {
    PLUGIN_NO_PROCESS_FILE = 0,
    PLUGIN_PROCESS_FILE = 1,
} plugin_file_action;

/*
 * Operations for a user-defined plugin library, allowing the user to make custom
 * modifications to the databases as GUFI runs.
 */
struct plugin_operations {
    plugin_type type;

    /*
     * One-time initialization
     *
     * Return 0 for success, non-0 for error
     *
     * If the plugin does SQLite 3 operations, should call sqlite3_initialize()
     */
    int (*global_init)(struct input *in);

    /*
     * One-time per-thread initialization.
     *
     * `db` is the thread's database handle in tools that have one
     * (gufi_query, gufi_vt). It is NULL in tools whose databases are
     * per-DIRECTORY rather than per-thread -- gufi_dir2index -- so a
     * plugin that dereferences it must tolerate NULL.
     *
     * Commonly used to define SQLite3 UDFs that need no context. May also
     * return state through `thread_data`, which GUFI keeps for the life of
     * the thread and hands back to ctx_init() and thread_exit(). That is
     * the only hook whose lifetime spans directories within one thread:
     * ctx_init() runs once per directory, so anything it allocates dies
     * with the directory.
     *
     * Return 0 for success, non-0 for error. The error contract is why
     * this takes an out-param rather than returning the pointer the way
     * ctx_init() does -- ctx_init cannot fail, this can, and NULL is a
     * legitimate "no state".
     */
    int (*thread_init)(sqlite3 *db, void **thread_data);

    /*
     * Returns whether a directory should be processed and/or
     * descended into
     */
    plugin_dir_action (*dir_action)(void *ptr);

    /*
     * Give the user an opportunity to initialize any state for the
     * current context. The returned pointer is passed to all
     * subsequent operations as `user_data`.
     *
     * `thread_data` is whatever thread_init() returned for the calling
     * thread, so per-directory state can reach a per-thread cache. It is
     * NULL if the plugin has no thread_init or returned nothing.
     */
    void *(*ctx_init)(void *ptr, void *thread_data);

    /*
     * Provide an entry's stat metadata from the plugin's own data
     * source instead of calling statx (GUFI#196).
     *
     * Called before the entry is inserted, so the plugin can fully
     * populate work->statuso (and entry_data, e.g. type / linkname)
     * that the insert and the summary/treesummary rollups depend on.
     *
     * Return 1 if the plugin fully populated the stat metadata (the
     * caller then SKIPS statx); return 0 to fall back to statx.
     *
     * This is the per-plugin "PROVIDES_STAT" capability: a plugin that
     * implements this REPLACES statx for the entries it handles; a
     * plugin that leaves it NULL (the default) AUGMENTS the
     * statx-derived row in process_file as before. Existing plugins
     * (lustre, marfs, ...) are unaffected.
     */
    int (*stat_file)(void *ptr, void *user_data);

    /* Process a directory before it gets inserted into the database */
    void (*pre_process_dir)(void *ptr, void *user_data);

    /* Process a file before it gets inserted into the database */
    plugin_file_action (*pre_process_file)(void *ptr, void *user_data);

    /* Process a directory after it gets inserted into the database */
    void (*post_process_dir)(void *ptr, void *user_data);

    /* Process a file after it gets inserted into the database*/
    void (*post_process_file)(void *ptr, void *user_data);

    /* Clean up any state for the current context */
    void (*ctx_exit)(void *ptr, void *user_data);

    /* Clean up any thread_init state. `thread_data` is whatever
       thread_init() returned for this thread. */
    void (*thread_exit)(sqlite3 *db, void *thread_data);

    /*
     * One-time cleanup
     *
     * If the plugin does SQLite 3 operations, should call sqlite3_shutdown()
     */
    void (*global_exit)(struct input *in);
};

/* none of these pointers can be NULL */
struct plugin {
    /* reference; for debugging */
    const char *filename;

    /* dlopen(3) handle to a plugin shared library */
    void *handle;

    /* Holds pointers to plugin functions for running custom user code to manipulate the databases. */
    const struct plugin_operations *ops;
};

struct plugin *load_plugin_library(const char *plugin_arg, const size_t len);
/* not exposing unload_plugin_library() */

struct plugins {
    struct plugin **plugins; /* list of struct plugin *; need array to go forward and backwards */
    size_t count;
    size_t initialized;      /* number of plugins to call global_exit() on */
    size_t nthreads;
    void ***user_data;       /* user_data[thread id][plugin index]   -- per DIRECTORY, from ctx_init  */
    void ***thread_data;     /* thread_data[thread id][plugin index] -- per THREAD, from thread_init */
};

/* DOES NOT call load_plugin_library() */
struct plugins *plugins_init(struct plugins *plugins, const size_t count, const size_t nthreads);

/* calls unload_plugin_library() */
void plugins_destroy(struct plugins *plugins);

/*
 * Make sure all plugins have the correct type
 *
 * This should be called before plugins_global_init()
 *
 * @return success: return plugins->count
 *         error:   return the index where the type is bad
 */
size_t plugins_check_type(struct plugins *plugins, const plugin_type accepted);

/*
 * Run same plugin op for all plugins in the correct order
 *
 * @param global      single global object passed to global init/exit
 * @param ctx         single common ctx across all plugins
 * @param tid         QPTPool thread id
 *
 * plugins_global_init()
 * @return plugins->initialized
 *         on error, stop, call plugins_global_exit() for previously
 *         successfully initialized plugins, and return error
 */
size_t             plugins_global_init      (struct plugins* plugins, struct input *in);
size_t             plugins_thread_init      (struct plugins *plugins, sqlite3 *db, const size_t tid);
plugin_dir_action  plugins_dir_action       (struct plugins* plugins, void* ctx);
void               plugins_ctx_init         (struct plugins* plugins, void* ctx, const size_t tid);
/*
 * Give plugins a chance to provide stat metadata instead of statx.
 * Returns 1 if some plugin fully populated the entry's stat (caller
 * should SKIP statx), 0 otherwise (caller should call statx). See the
 * stat_file hook in struct plugin_operations (GUFI#196).
 */
int                plugins_stat_file        (struct plugins* plugins, void* ctx, const size_t tid);
void               plugins_pre_process_dir  (struct plugins* plugins, void* ctx, const size_t tid);
plugin_file_action plugins_pre_process_file (struct plugins* plugins, void* ctx, const size_t tid);
void               plugins_post_process_dir (struct plugins* plugins, void* ctx, const size_t tid);
void               plugins_post_process_file(struct plugins* plugins, void* ctx, const size_t tid);
void               plugins_ctx_exit         (struct plugins* plugins, void* ctx, const size_t tid);
void               plugins_thread_exit      (struct plugins *plugins, sqlite3 *db, const size_t tid);

/* Tear down the first `inited` thread slots, newest first. For callers
   that set up one slot per thread in a loop -- including one whose loop
   failed part way and must unwind only what it created. */
void               plugins_thread_exit_all  (struct plugins *plugins, sqlite3 *db, const size_t inited);
void               plugins_global_exit      (struct plugins* plugins, struct input *in);

/* common plugin ptr struct (don't have to use; here to reduce duplicate struct definitions) */
typedef struct PluginCommonStruct {
    sqlite3 *db;
    struct work *work;
    struct entry_data *ed;
    struct sum *summary;
    void *data; /* any extra data to pass along */
} PCS_t;

#ifdef __cplusplus
}
#endif

#endif
