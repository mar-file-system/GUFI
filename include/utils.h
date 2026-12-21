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



#ifndef UTILS_H
#define UTILS_H

#include <dirent.h>
#include <grp.h>
#include <pwd.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/types.h>

#include "SinglyLinkedList.h"
#include "bf.h"
#include "descend.h"
#include "plugin.h"
#include "xattrs.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Wrapper around snprintf to catch issues and print them to stderr */
int SNPRINTF(char *str, size_t size, const char *format, ...);

/* Open a path securely and return its file descriptor */
int secure_openat(int dirfd, const char *path, int flags, mode_t perms);

/* Open a path securely and return a FILE * */
FILE *secure_fopen(const char *path, const char *mode, mode_t perms);

/* Equivalent to snprintf printing only strings. Variadic arguments
   should be pairs of strings and their lengths (to try to prevent
   unnecessary calls to strlen). Make sure to typecast the lengths
   to size_t or weird bugs may occur */
size_t SNFORMAT_S(char *dst, const size_t dst_len, size_t count, ...);

/* same as SNFORMAT_S, but allocates space for caller */
size_t SNFORMAT_S_ALLOC(char **dst, size_t count, ...);

/* escape single quotes in a str_t for safe SQL string literal embedding */
str_t *str_sql_escape_single_quotes(const str_t *src);

#define MIN_ASSIGN_LHS(lhs, rhs) if ((lhs) > (rhs)) { (lhs) = (rhs); }
#define MAX_ASSIGN_LHS(lhs, rhs) if ((lhs) < (rhs)) { (lhs) = (rhs); }

static inline uint64_t min(const uint64_t lhs, const uint64_t rhs) {
    return (lhs < rhs)?lhs:rhs;
}

static inline uint64_t max(const uint64_t lhs, const uint64_t rhs) {
    return (lhs > rhs)?lhs:rhs;
}

static inline void set_no_print_errno(uint64_t *bitfield, const int err) {
    if (bitfield) {
        bitfield[err >> 6] |= 1ULL << (err & 0x3f);
    }
}

/* if bit is set, do not print error message */
static inline int no_print_errno_set(const uint64_t *bitfield, const int err) {
    if (!bitfield) {
        return 0;
    }
    return (bitfield[err >> 6] >> (err & 0x3f)) & 1;
}

uint64_t get_queue_limit(const uint64_t target_memory_footprint, const uint64_t nthreads);

int zeroit(struct sum *summary);

int sumit(struct sum *summary, struct work *work, struct entry_data *data);

int tsumit (struct sum *sumin, struct sum *smout);

/*
 * given a possibly-multi-level path of directories (final component is
 * also a dir), create the parent dirs all the way down.
 */
int mkpath(char *path, const mode_t mode, const uid_t uid, const gid_t gid);

int dupdir(char *path, const mode_t mode, const uid_t uid, const gid_t gid);

/* dupdir specifically for index root creation */
sll_t *duproot_start(char *path);                /* create root with 700 perms */
void duproot_end(char *path, sll_t **slashes);   /* set created dirs with 775 perms */

int shortpath(const char *name, char *nameout, char *endname);

/* convert a mode to a human readable string */
char *modetostr(char *str, const size_t size, const mode_t mode);

/* find the index of the first match, walking backwards */
size_t trailing_match_index(const char *str, size_t len,
                            const char *match, const size_t match_count);

/* find the index of the first non-match, walking backwards */
size_t trailing_non_match_index(const char *str, size_t len,
                                const char *not_match, const size_t not_match_count);

/*
 * convenience function to find first slash before the basename
 *
 * used for processing input paths that have been run through realpath
 */
size_t dirname_len(const char *path, size_t len);

/* strstr/strtok replacement */
char *split(char *src, const char *delim, const size_t delim_len, const char *end);

/* getline_fd for seekable file descriptors */
ssize_t getline_fd_seekable(char **lineptr, size_t *n, int fd, off_t *offset, const size_t default_size);

/* getline_fd for unseekable file descriptors */
ssize_t getline_fd_stream(char **lineptr, size_t *n, int fd, const size_t default_size);

ssize_t copyfd(int src_fd, off_t src_off,
               int dst_fd, off_t dst_off,
               size_t size);

/* replace root of actual path being walked with original user inputted root */
char *present_user_path(const char *path, size_t path_len,
                        str_t *root_parent, const size_t root_basename_len, str_t *orig_root);

/* set metadata on given path */
void set_metadata(const char *path, struct stat *st, struct xattrs *xattrs);

void dump_memory_usage(FILE *out);

/* write as much as possible up to size bytes */
ssize_t write_size(const int fd, const void *data, const size_t size);

/* read as much as possible up to size bytes */
ssize_t read_size(const int fd, void *buf, const size_t size);

/* Get a directory file descriptor from a given DIR *, infallibly */
int gufi_dirfd(DIR *d);

#if HAVE_STATX
/* useful if calling statx without the wrapper function */
void statx_to_work(struct statx *stx, struct stat *st, time_t *crtime);
#endif

/* try to call statx if available, otherwise, call stat */
int stat_wrapper(const char *name, struct stat *st, time_t *crtime,
                 StatCalled *stat_called, const int print_err, const uint64_t *no_print_errno);
/* try to call statx if available, otherwise, call lstat */
int lstat_wrapper(const char *name, struct stat *st, time_t *crtime,
                  StatCalled *stat_called, const int print_err, const uint64_t *no_print_errno);
int fstatat_wrapper(struct work *entry, struct entry_data *ed, const int nofollow_symlink, /* 0 or AT_SYMLINK_NOFOLLOW */
                    const int print_err, const uint64_t *no_print_errno);

/* make sure --path-list is followed by at most 1 root directory argument */
int bad_partial_walk(struct input *in, const size_t root_count);

/* check if --path-list is set (root_count is not strictly necessary) */
int doing_partial_walk(struct input *in, const size_t root_count);

/*
 * attach directory paths directly to the root path and
 * run starting at --min-level instead of walking to --min-level first
 *
 * if min_level == 0, root is ignored
 *
 * used by gufi_dir2index and gufi_dir2trace
 */
ssize_t process_path_list(struct input *in, struct work *root,
                          QPTPool_ctx_t *ctx, QPTPool_f func);

/* write to a buffer that is automatically resized */
int write_with_resize(char **buf, size_t *size, size_t *offset,
                      const char *fmt, ...);

/* check if the current directory should be processed */
int dir_match(struct input *in, struct stat *st);

/* common opendir code wrapper */
DIR *opendir_wrapper(const char *name, const int o_flags, const uint64_t *no_print_errno);

/* convert aggregated list of --plugin strings to a struct plugins */
size_t args_to_plugins(sll_t *args, struct plugins *plugins, const size_t nthreads);

int getpwuid_wrapper(const uid_t uid, struct passwd *pw, struct passwd **res, char **buf, char **err_msg, size_t *err_len);
int getgrgid_wrapper(const gid_t gid, struct group *grp, struct group **res,  char **buf, char **err_msg, size_t *err_len);

#ifdef __cplusplus
}
#endif

#endif
