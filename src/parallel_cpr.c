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
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "QueuePerThreadPool.h"
#include "bf.h"
#include "str.h"
#include "utils.h"

struct PoolArgs {
    struct input in;
    str_t dst;
};

static str_t create_dst_name(const str_t *dst_root, struct work *work) {
    str_t dst;
    dst.len = SNFORMAT_S_ALLOC(&dst.data, 3,
                               dst_root->data, dst_root->len,
                               "/", (size_t) 1,
                               work->name + work->root_parent.len, work->name_len - work->root_parent.len);
    return dst; /* return by value instead of returning newly allocated pointer that needs to be cleaned up */
}

static int set_xattrs(const char *name, struct xattrs *xattrs) {
    int rc = 0;
    for (size_t i = 0; i < xattrs->count; i++) {
        struct xattr *xattr = &xattrs->pairs[i];

        if (SETXATTR(name, xattr->name, xattr->value, xattr->value_len) != 0) {
            const int err = errno;
            fprintf(stderr, "Error: Could not set xattr %s=%s on \"%s\": %s (%d)\n",
                    xattr->name, xattr->value, name, strerror(err), err);
            rc = 1;
        }
    }
    return rc;
}

struct work_data {
    struct work work;
    struct entry_data ed;
};

#define print_error_and_goto(msg, path, label)      \
    const int err = errno;                          \
    fprintf(stderr, "Error: %s \"%s\": %s (%d)\n",  \
            msg, path, strerror(err), err);         \
    rc = 1;                                         \
    goto label

/* copy a single file in a single thread */
static int cpr_file(QPTPool_ctx_t *ctx, void *data) {

    struct PoolArgs *pa = (struct PoolArgs *) QPTPool_get_args_internal(ctx);
    struct work_data *wd = (struct work_data *) data;
    struct work *work = &wd->work;
    struct entry_data *ed = &wd->ed;

    int rc = 0;

    struct stat *st = &work->statuso;

    /* need the actual size */
    if (work->stat_called != NOT_STATX_CALLED) {
        if (lstat(work->name, st) != 0) {
            print_error_and_goto("Could not lstat file", work->name, cleanup);
        }
    }

    const int src_fd = secure_openat(AT_FDCWD, work->name, O_RDONLY, 0);
    if (src_fd < 0) {
        print_error_and_goto("Could not open file", work->name, cleanup);
    }

    const str_t dst = create_dst_name(&pa->dst, work);

    const int dst_fd = secure_openat(AT_FDCWD, dst.data, O_WRONLY | O_CREAT | O_TRUNC | O_EXCL, st->st_mode);
    if (dst_fd < 0) {
        print_error_and_goto("Could not open file", dst.data, free_name);
    }

    if (copyfd(src_fd, 0, dst_fd, 0, st->st_size) != st->st_size) {
        close(dst_fd);
        print_error_and_goto("Could not copy file", work->name, free_name);
    }

    close(dst_fd);

  free_name:
    rc = set_xattrs(dst.data, &ed->xattrs);

    xattrs_cleanup(&ed->xattrs);

    free(dst.data);

    close(src_fd);

  cleanup:
    free(wd);

    return rc;
}

static int cpr_link(struct work *work, struct entry_data *ed, const str_t *dir_path) {
    int rc = 0;

    /* need to give users ability to force overwriting of links */

    const str_t dst = create_dst_name(dir_path, work);

    if (symlink(ed->linkname, dst.data) != 0) {
        print_error_and_goto("Could not create link", dst.data, cleanup);
    }

  cleanup:
    free(dst.data);

    return rc;
}

struct enqueue_nondir_args {
    QPTPool_ctx_t *ctx;
    struct PoolArgs *pa;
};

static int enqueue_nondir(struct work *work, struct entry_data *ed, void *nondir_args) {
    struct enqueue_nondir_args *args = (struct enqueue_nondir_args *) nondir_args;

    if (S_ISREG(work->statuso.st_mode)) {
        struct work_data *wd = calloc(1, sizeof(*wd) + work->name_len + 1);
        memcpy(&wd->work, work, sizeof(wd->work));
        wd->work.name = (char *) &wd[1];
        memcpy(wd->work.name, work->name, work->name_len);
        xattrs_setup(&wd->ed.xattrs);
        memcpy(&wd->ed, ed, sizeof(*ed));

        if (args->pa->in.process_xattrs) {
            wd->ed.xattrs.pairs = NULL;
            xattrs_alloc(&wd->ed.xattrs);
            memcpy(wd->ed.xattrs.pairs, ed->xattrs.pairs, ed->xattrs.count * sizeof(struct xattr));
        }

        /* enqueue files instead of copying them right here because they might be enormous */
        QPTPool_enqueue(args->ctx, cpr_file, wd);
    }
    else if (S_ISLNK(work->statuso.st_mode)) {
        /* copy right here since symlinks should not take much time to copy */
        cpr_link(work, ed, &args->pa->dst);
    }

    return 0;
}

/* set up the copied directory and enqueue per-file copy threads */
static int cpr_dir(QPTPool_ctx_t *ctx, void *data) {
    struct PoolArgs *pa = (struct PoolArgs *) QPTPool_get_args_internal(ctx);
    struct work *work = (struct work *) data;

    int rc = 0;

    DIR *dir = opendir_wrapper(work->name, 0, NULL); /* O_NOFOLLOW not needed here (this path is known to be a dir) */
    if (!dir) {
        goto cleanup;
    }

    if (lstat_wrapper(work->name, &work->statuso, &work->crtime,
                      &work->stat_called, 0, 0) != 0) {
        print_error_and_goto("Could not lstat directory", work->name, close_dir);
    }

    const str_t dst = create_dst_name(&pa->dst, work);

    /* ensure parent directory exists before processing children */
    if (mkdir(dst.data, work->statuso.st_mode & 0777) != 0) {
        if (errno != EEXIST) {
            print_error_and_goto("Could not create directory", dst.data, free_dst);
        }
    }

    if (chown(dst.data, work->statuso.st_uid, work->statuso.st_gid) != 0) {
        print_error_and_goto("Could not chown directory", dst.data, free_dst);
    }

    struct enqueue_nondir_args nondir_args = {
        .ctx = ctx,
        .pa = pa,
    };

    /* process children */
    descend(ctx, &pa->in, work, dir, 0,
            try_skip_lstat, NULL, NULL,
            cpr_dir,enqueue_nondir, &nondir_args,
            NULL);

    if (pa->in.process_xattrs) {
        struct xattrs xattrs;
        xattrs_setup(&xattrs);
        xattrs_get(work->name, &xattrs);
        rc = set_xattrs(dst.data, &xattrs);
        xattrs_cleanup(&xattrs);
    }

  free_dst:
    free(dst.data);

  close_dir:
    closedir(dir);

  cleanup:
    free(work);

    return rc;
}

/*
 * check if lhs contains rhs
 *
 * lhs and rhs should be absolute paths
 *
 * lhs and rhs are modified but should exit this function with their original values
 * flip changes the order of the paths printed
 *
 * returns -1 on error
 *          0 on lhs does not contain rhs
 *          1 on lhs containes rhs
 */
static int check_contains(char *lhs, char *rhs, const int flip) {
    struct stat lhs_st;
    if (stat(lhs, &lhs_st) != 0) {
        const int err = errno;
        fprintf(stderr, "Error: Cannot stat \"%s\": %s (%d)\n",
                lhs, strerror(err), err);
        return -1;
    }

    /* last path segment is not followed by a slash, so have to handle separately */
    struct stat rhs_st;
    if (stat(rhs, &rhs_st) != 0) {
        const int err = errno;
        fprintf(stderr, "Error: Cannot stat \"%s\": %s (%d)\n",
                rhs, strerror(err), err);
        return -1;
    }

    if (lhs_st.st_ino == rhs_st.st_ino) {
        fprintf(stderr, "Error: Not copying into itself: \"%s\" -> \"%s\"\n",
                flip?rhs:lhs, flip?lhs:rhs);
        return 1;
    }

    size_t len = trailing_match_index(rhs, strlen(rhs) - 1, "/", 1);
    while (len > 1) {
        rhs[len - 1] = '\0';

        const int stat_rc = stat(rhs, &rhs_st);
        rhs[len - 1] = '/';

        if (stat_rc != 0) {
            const int err = errno;
            fprintf(stderr, "Error: Cannot stat \"%s\": %s (%d)\n",
                    rhs, strerror(err), err); /* rhs is the full path, not the stat-ed path */
            return -1;
        }

        if (lhs_st.st_ino == rhs_st.st_ino) {
            fprintf(stderr, "Error: Not copying into itself: \"%s\" -> \"%s\"\n",
                    flip?rhs:lhs, flip?lhs:rhs);
            return 1;
        }

        len = trailing_match_index(rhs, len - 1, "/", 1);
    }

    return 0;
}

static int setup(const str_t *dst) {
    const mode_t old_umask = umask(0);
    umask(old_umask); /* reset umask */
    return dupdir(dst->data, ~old_umask & 0777, geteuid(), getegid());
}

static void sub_help(void) {
   printf("src...     directory to copy\n");
   printf("dst        directory to place sources under\n");
   printf("\n");
}

int main(int argc, char * argv[]) {
    const struct option options[] = {
        FLAG_HELP, FLAG_DEBUG, FLAG_VERSION, FLAG_THREADS,

        /* processing flags */
        FLAG_SET_XATTRS,

        FLAG_END
    };

    struct PoolArgs pa;
    process_args_and_maybe_exit(options, 2, "src... dst", &pa.in);

    /* parse positional args, following the options */
    /* does not have to be canonicalized */
    INSTALL_STR(&pa.dst, argv[argc - 1]);

    int rc = setup(&pa.dst);
    if (rc != 0) {
        fprintf(stderr, "Error: Cannot copy to \"%s\": %s (%d)\n",
                pa.dst.data, strerror(rc), rc);
        input_fini(&pa.in);
        return EXIT_FAILURE;
    }

    /* get realpath after set up to ensure the destination path exists */
    char *real_dst = realpath(pa.dst.data, NULL);
    if (!real_dst) {
        const int err = errno;
        fprintf(stderr, "Error: Cannot get realpath of \"%s\": %s (%d)\n",
                pa.dst.data, strerror(err), err);
        input_fini(&pa.in);
        return EXIT_FAILURE;
    }

    QPTPool_ctx_t *ctx = QPTPool_init(pa.in.maxthreads, &pa);
    if (QPTPool_start(ctx) != 0) {
        fprintf(stderr, "Error: Failed to start thread pool\n");
        QPTPool_destroy(ctx);
        free(real_dst);
        input_fini(&pa.in);
        return EXIT_FAILURE;
    }

    argc--;
    for (int i = idx; i < argc; i++) {
        const char *path = argv[i];

        struct stat st;
        if (lstat(path, &st) != 0) {
            const int err = errno;
            fprintf(stderr, "Error: Cannot lstat \"%s\": %s (%d)\n",
                    path, strerror(err), err);
            rc = 1;
            continue;
        }

        struct work *work = new_work_with_name(NULL, 0, path, strlen(path));

        /* remove trailing slashes (+ 1 to keep at least 1 character) */
        const size_t len = strlen(path);
        work->name_len = trailing_non_match_index(path + 1, len - 1, "/", 1) + 1;
        work->name[work->name_len] = '\0';
        work->basename_len = work->name_len - trailing_match_index(work->name, work->name_len, "/", 1);
        work->root_parent.data = (char *) path;
        work->root_parent.len = dirname_len(path, work->name_len);

        if (S_ISDIR(st.st_mode)) {
            char *real_path = realpath(path, NULL);

            /*
             * check if current source is under the destination
             * or if the destination is under the current source
             */
            const int contains = (check_contains(real_path, real_dst, 0) ||
                                  check_contains(real_dst, real_path, 1));

            free(real_path);

            if (contains) {
                rc = 1;
                free(work);
                continue;
            }

            QPTPool_enqueue(ctx, cpr_dir, work);
        }
        else if (S_ISLNK(st.st_mode)) {
            struct entry_data ed = {0};

            /* see man 2 readlink */
            const ssize_t link_len = readlink(work->name, ed.linkname, sizeof(ed.linkname));
            if ((link_len < 0) || (link_len == sizeof(ed.linkname))) {
                const int err = errno;
                fprintf(stderr, "Error: Could not read link \"%s\": %s (%d)\n",
                        work->name, strerror(err), err);
                rc = 1;
            }
            else {
                ed.linkname[link_len] = '\0';

                /* copy right here instead of enqueuing */
                cpr_link(work, &ed, &pa.dst);
            }

            free(work);
        }
        else if (S_ISREG(st.st_mode)) {
            struct work_data *wd = calloc(1, sizeof(*wd) + work->name_len + 1);
            memcpy(&wd->work, work, sizeof(wd->work));
            wd->work.name = (char *) &wd[1];
            memcpy(wd->work.name, work->name, work->name_len);

            xattrs_setup(&wd->ed.xattrs);

            if (pa.in.process_xattrs) {
                xattrs_get(work->name, &wd->ed.xattrs);
            }

            QPTPool_enqueue(ctx, cpr_file, wd);

            free(work);
        }
        else {
            free(work);
            fprintf(stderr, "Not copying \"%s\"\n", path);
            rc = 1;
        }
    }

    QPTPool_stop(ctx);
    const uint64_t threads_started   = QPTPool_threads_started(ctx);
    const uint64_t threads_completed = QPTPool_threads_completed(ctx);
    QPTPool_destroy(ctx);

    free(real_dst);

    input_fini(&pa.in);

    return ((rc == 0) && (threads_started == threads_completed))?EXIT_SUCCESS:EXIT_FAILURE;
}
