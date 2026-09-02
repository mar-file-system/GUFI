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
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "compress.h"
#include "descend.h"
#include "utils.h"

#ifdef QPTPOOL_SWAP
static int work_serialize_and_free(const int fd, QPTPool_f func, void *work, size_t *size) {
    struct work *w = (struct work *) work;
    const size_t len = w->compressed.yes?w->compressed.len:sizeof(*w);

    return QPTPool_generic_serialize_and_free(fd, func, work, len, size);
}
#endif

static struct work *try_skip_stat3_wrapper(struct dirent *entry, struct work *work, const uint64_t *no_print_errno,
                                           int (*stat3_wrapper)(const char *name, struct stat *st, time_t *crtime,
                                                                StatCalled *stat_called, const int print_err, const uint64_t *no_print_errno)) {
    work->statuso.st_ino = entry->d_ino;

    switch (entry->d_type) {
        case DT_DIR:
            work->statuso.st_mode = S_IFDIR;
            break;
        case DT_LNK:
            /*
             * Follow symlinks when stat3_wrapper resolves them (stat(2)).
             * Callers using lstat(2) still see the link itself.
             */
            if (stat3_wrapper != lstat_wrapper) {
                if (stat3_wrapper(work->name, &work->statuso, &work->crtime,
                                  &work->stat_called, 1, no_print_errno) != 0) {
                    return NULL;
                }
            }
            else {
                work->statuso.st_mode = S_IFLNK;
            }
            break;
        case DT_REG:
            work->statuso.st_mode = S_IFREG;
            break;
        case DT_FIFO:
        case DT_SOCK:
        case DT_CHR:
        case DT_BLK:
            break;
        case DT_UNKNOWN:
        default:
            /* some filesystems don't support d_type - fall back to calling lstat */
            if (stat3_wrapper(work->name, &work->statuso, &work->crtime,
                              &work->stat_called, 1, no_print_errno) != 0) {
                return NULL;
            }
            break;
    }
    return work;
}

struct work *try_skip_stat(struct dirent *entry, struct work *work, const uint64_t *no_print_errno) {
    return try_skip_stat3_wrapper(entry, work, no_print_errno, stat_wrapper);
}

struct work *try_skip_lstat(struct dirent *entry, struct work *work, const uint64_t *no_print_errno) {
    return try_skip_stat3_wrapper(entry, work, no_print_errno, lstat_wrapper);
}

/*
 * Push the subdirectories in the current directory onto the queue
 * and process non directories using a user provided function.
 *
 * processdir() should always free the work item it is
 * processing. processnondir() should not free the work item it is
 * processing. This is an artifact left over from when the work item
 * was allocated on the stack and only copied to a dynamically
 * allocated space when the entry was a directory.
 */
int descend(QPTPool_ctx_t *ctx,
            struct input *in, struct work *work,
            DIR *dir, const int skip_db,
            struct work *(*try_skip_stat3)(struct dirent *entry, struct work *work, const uint64_t *no_print_errno),
            wrap_dir_f wrap_dir, void *wrap_dir_ptr,
            QPTPool_f processdir, process_nondir_f processnondir, void *nondir_args,
            struct descend_counters *counters, plugin_dir_action *process_dir) {
    if (!work) {
        return 1;
    }

    trie_t *skip_names = in->skip;

    struct descend_counters ctrs;
    memset(&ctrs, 0, sizeof(ctrs));

    /*
     * check current level because files/links are
     * in the same level as the directory
     */
    if (work->level <= in->max_level) {
        /* calculate once */
        const size_t next_level = work->level + 1;
        const size_t recursion_level = work->recursion_level + 1;

        int d_fd = gufi_dirfd(dir);

        struct dirent *dir_child = NULL;
        while ((dir_child = readdir(dir))) {
            const size_t len = strlen(dir_child->d_name);

            const int skip = (
                /* skip ., .., and anything else in skip_names */
                trie_search(skip_names, dir_child->d_name, len, NULL) ||
                /* skip db.db */
                (skip_db && (len == DBNAME_LEN) && (strncmp(dir_child->d_name, DBNAME, DBNAME_LEN) == 0))
            );

            if (skip) {
                continue;
            }

            struct work *child = new_work_with_index_name(work->name, work->name_len, dir_child->d_name, len, 
                                                          work->index_name, work->index_name_len, dir_child->d_name, len);

            child->statuso.st_ino = dir_child->d_ino;

            if (!try_skip_stat3(dir_child, child, in->no_print_errno)) {
                free(child);
                continue;
            }

            child->orig_root = work->orig_root;
            child->basename_len = len;
            child->level = next_level;
            child->root_parent = work->root_parent;
            child->root_basename_len = work->root_basename_len;
            // set the child pinode to the current pinode if we're not including this dir in the index path
            if (*process_dir == PLUGIN_NO_PROCESS_DIR) {
                child->pinode = work->pinode;
            } else {
                child->pinode = work->statuso.st_ino;
            }

            struct entry_data child_ed;
            memset(&child_ed, 0, sizeof(child_ed));
            child_ed.parent_fd = -1;

            /* push subdirectories onto the queue */
            if (S_ISDIR(child->statuso.st_mode)) {
                /*
                 * check the next level because the subdirectory is
                 * NOT in the same level as the parent directory
                 */
                if (next_level <= in->max_level) {
                    child_ed.type = 'd';

                    if (processdir) {
                        if (!in->subdir_limit || (ctrs.dirs < in->subdir_limit)) {
                            if (wrap_dir) {
                                /* wrapped child structs are not compressed */
                                QPTPool_enqueue(ctx, processdir, wrap_dir(child, wrap_dir_ptr));
                            }
                            else {
                                struct work *copy = compress_struct(in->compress, child, struct_work_size(child));
                                #ifdef QPTPOOL_SWAP
                                QPTPool_enqueue_swappable(ctx, processdir, copy,
                                                          work_serialize_and_free, QPTPool_generic_alloc_and_deserialize);
                                #else
                                QPTPool_enqueue(ctx, processdir, copy);
                                #endif
                            }
                        }
                        else {
                            /*
                             * If this directory has too many subdirectories,
                             * process the current subdirectory here instead
                             * of enqueuing it. This only allows for one
                             * subdirectory work item to be allocated at a
                             * time instead of all of them, reducing overall
                             * memory usage. This branch is only applied at
                             * this level, so small subdirectories will still
                             * enqueue work, and large subdirectories will
                             * still enqueue some work and process the
                             * remaining in-situ.
                             *
                             * Return value should probably be used.
                             */
                            child->recursion_level = recursion_level;
                            if (wrap_dir) {
                                processdir(ctx, wrap_dir(child, wrap_dir_ptr));
                            }
                            else {
                                processdir(ctx, child);
                            }

                            ctrs.dirs_insitu++;
                        }
                    }
                    else {
                        free(child);
                    }

                    /* count directories whether or not there was a function to process it */
                    ctrs.dirs++;
                }
                else {
                    /* skip enqueuing and just free */
                    free(child);
                }

                continue;
            }
            /* non directories */
            else if (S_ISLNK(child->statuso.st_mode)) {
                child_ed.type = 'l';
                const ssize_t link_len = readlink(child->name, child_ed.linkname, sizeof(child_ed.linkname) - 1);
                if (link_len < 0) {
                    const int err = errno;
                    fprintf(stderr, "Warning: Could not read link: \"%s\": %s (%d)\n",
                            child->name, strerror(err), err);
                    free(child);
                    continue;
                }
                child_ed.linkname[link_len] = '\0';
            }
            else if (S_ISREG(child->statuso.st_mode)) {
                child_ed.type = 'f';
            }
            else {
                /* other types are not stored */
                free(child);
                continue;
            }

            /* if this directory was processed, process the files/links */
            if (in->min_level <= work->level) {
                ctrs.nondirs++;

                if (processnondir) {
                    if (in->process_xattrs) {
                        xattrs_setup(&child_ed.xattrs);
                        xattrs_get(child->name, &child_ed.xattrs);
                    }

                    child_ed.parent_fd = d_fd;
                    processnondir(child, &child_ed, nondir_args);
                    ctrs.nondirs_processed++;

                    if (in->process_xattrs) {
                        xattrs_cleanup(&child_ed.xattrs);
                    }
                }
            }

            free(child);
        }
    }

    if (counters) {
        *counters = ctrs;
    }

    return 0;
}

void decompress_work(struct work **dst, void *src) {
    decompress_struct((void **) dst, src);
    (*dst)->name = (char *) &(*dst)[1];
    (*dst)->index_name = (*dst)->name + (*dst)->name_len + 1;
}
