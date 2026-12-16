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
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "SinglyLinkedList.h"
#include "config.h"
#include "trace.h"
#include "utils.h"
#include "xattrs.h"

/*
 * Trace files are sequences of directory "stanzas". A stanza is one
 * line of directory metadata followed by zero or more lines of file
 * and symlink metadata. Stanzas can appear in any order within in a
 * single trace file and can appear in any per-thread trace file.
 *
 * Each line of a trace file contains the following columns the
 * following order:
 *
 * Name        C Type         Comments
 * --------------------------------------------------------------------
 * name        char *         4 hex character big endian length + name of entry from the starting path
 * type        char           d[irectory], f[ile], or [sym]l[ink]
 * dev         dev_t          Stored into struct stat
 * inode       ino_t          Stored into struct stat
 * mode        mode_t         Stored into struct stat
 * nlink       nlink_t        Stored into struct stat
 * uid         uid_t          Stored into struct stat
 * gid         gid_t          Stored into struct stat
 * size        off_t          Stored into struct stat
 * block size  blksize_t      Stored into struct stat
 * blocks      blkcnt_t       Stored into struct stat
 * atime       time_t         Stored into struct stat
 * mtime       time_t         Stored into struct stat
 * ctime       time_t         Stored into struct stat
 * linkname    char[4096]     4 hex character big endian length + the linkname
 * xattrs      struct xattrs  4 hex character big endian length + 4 hex character xattr pair count [+ xattr name + XATTRDELIM + xattr value + XATTRDELIM]...
 * crtime      time_t         Creation Time, if available
 * ossint1     int            OS Specific Integer
 * ossint2     int            OS Specific Integer
 * ossint3     int            OS Specific Integer
 * ossint4     int            OS Specific Integer
 * osstext1    char[1024]     OS Specific Text
 *                            4 hex character big endian length + the string
 * osstext2    char[1024]     OS Specific Text
 *                            4 hex character big endian length + the string
 * pinode      long long int  Parent inode of the current entry
 *
 *
 * Note that the 4 hex characters do not count against the length of
 * the string. An osstext1 can have a length of 1023 (-1 for the NULL
 * terminator).
 */

int externaltofile(FILE *file, const char delim, const char *path) {
    return fprintf(file, "%" PATH_PREFIX_FORMAT "%s%ce%c\n",
                   strlen(path),
                   path,       delim,
                               delim);
}

int worktofile(FILE *file, const char delim, const size_t prefix_len, struct work *work, struct entry_data *ed) {
    if (!file || !work || !ed) {
        return -1;
    }

    int count = 0;

    count += fprintf(file, "%" PATH_PREFIX_FORMAT, work->name_len - prefix_len);
    count += fwrite(work->name + prefix_len, 1, work->name_len - prefix_len, file);
    count += fwrite(&delim, 1, 1, file);
    count += fwrite(&ed->type, 1, 1, file);
    count += fwrite(&delim, 1, 1, file);
    count += fprintf(file, "%" STAT_dev    "%c", work->statuso.st_dev,     delim);
    count += fprintf(file, "%" STAT_ino    "%c", work->statuso.st_ino,     delim);
    count += fprintf(file, "%" STAT_mode   "%c", work->statuso.st_mode,    delim);
    count += fprintf(file, "%" STAT_nlink  "%c", work->statuso.st_nlink,   delim);
    count += fprintf(file, "%" STAT_uid    "%c", work->statuso.st_uid,     delim);
    count += fprintf(file, "%" STAT_gid    "%c", work->statuso.st_gid,     delim);
    count += fprintf(file, "%" STAT_size   "%c", work->statuso.st_size,    delim);
    count += fprintf(file, "%" STAT_bsize  "%c", work->statuso.st_blksize, delim);
    count += fprintf(file, "%" STAT_blocks "%c", work->statuso.st_blocks,  delim);
    count += fprintf(file, "%ld%c",              work->statuso.st_atime,   delim);
    count += fprintf(file, "%ld%c",              work->statuso.st_mtime,   delim);
    count += fprintf(file, "%ld%c",              work->statuso.st_ctime,   delim);

    const size_t linkname_len = strlen(ed->linkname);
    count += fprintf(file, "%" PATH_PREFIX_FORMAT, linkname_len);
    count += fwrite(ed->linkname, 1, linkname_len, file);
    count += fwrite(&delim, 1, 1, file);

    count += xattrs_to_file(file, &ed->xattrs, XATTRDELIM);
    count += fprintf(file, "%c",                                           delim);
    count += fprintf(file, "%ld%c",              work->crtime,             delim);
    count += fprintf(file, "%d%c",               ed->ossint1,              delim);
    count += fprintf(file, "%d%c",               ed->ossint2,              delim);
    count += fprintf(file, "%d%c",               ed->ossint3,              delim);
    count += fprintf(file, "%d%c",               ed->ossint4,              delim);

    const size_t osstext1_len = strlen(ed->osstext1);
    count += fprintf(file, "%" OSSTEXT_PREFIX_FORMAT, osstext1_len);
    count += fwrite(ed->osstext1, 1, osstext1_len, file);
    count += fwrite(&delim, 1, 1, file);

    const size_t osstext2_len = strlen(ed->osstext2);
    count += fprintf(file, "%" OSSTEXT_PREFIX_FORMAT, osstext2_len);
    count += fwrite(ed->osstext2, 1, osstext2_len, file);
    count += fwrite(&delim, 1, 1, file);

    count += fprintf(file, "%" STAT_ino "%c",    work->pinode,             delim);
    count += fprintf(file, "\n");

    return count;
}

int worktobuffer(char **buf, size_t *size, size_t *offset,
                 const char delim, const size_t prefix_len,
                 struct work *work, struct entry_data *ed) {
    if (!buf || !size || !offset || !work || !ed) {
        return -1;
    }

    const size_t orig_offset = *offset;

    write_with_resize(buf, size, offset, "%" PATH_PREFIX_FORMAT,  work->name_len - prefix_len);
    write_with_resize(buf, size, offset, "%s%c",               work->name + prefix_len,  delim);

    write_with_resize(buf, size, offset, "%c%c",               ed->type,                 delim);
    write_with_resize(buf, size, offset, "%" STAT_dev    "%c", work->statuso.st_dev,     delim);
    write_with_resize(buf, size, offset, "%" STAT_ino    "%c", work->statuso.st_ino,     delim);
    write_with_resize(buf, size, offset, "%" STAT_mode   "%c", work->statuso.st_mode,    delim);
    write_with_resize(buf, size, offset, "%" STAT_nlink  "%c", work->statuso.st_nlink,   delim);
    write_with_resize(buf, size, offset, "%" STAT_uid    "%c", work->statuso.st_uid,     delim);
    write_with_resize(buf, size, offset, "%" STAT_gid    "%c", work->statuso.st_gid,     delim);
    write_with_resize(buf, size, offset, "%" STAT_size   "%c", work->statuso.st_size,    delim);
    write_with_resize(buf, size, offset, "%" STAT_bsize  "%c", work->statuso.st_blksize, delim);
    write_with_resize(buf, size, offset, "%" STAT_blocks "%c", work->statuso.st_blocks,  delim);
    write_with_resize(buf, size, offset, "%ld%c",              work->statuso.st_atime,   delim);
    write_with_resize(buf, size, offset, "%ld%c",              work->statuso.st_mtime,   delim);
    write_with_resize(buf, size, offset, "%ld%c",              work->statuso.st_ctime,   delim);


    write_with_resize(buf, size, offset, "%" PATH_PREFIX_FORMAT, strlen(ed->linkname));
    write_with_resize(buf, size, offset, "%s%c",               ed->linkname,             delim);

    xattrs_to_buffer (buf, size, offset, &ed->xattrs, XATTRDELIM);
    write_with_resize(buf, size, offset, "%c",                                           delim);
    write_with_resize(buf, size, offset, "%ld%c",              work->crtime,             delim);
    write_with_resize(buf, size, offset, "%d%c",               ed->ossint1,              delim);
    write_with_resize(buf, size, offset, "%d%c",               ed->ossint2,              delim);
    write_with_resize(buf, size, offset, "%d%c",               ed->ossint3,              delim);
    write_with_resize(buf, size, offset, "%d%c",               ed->ossint4,              delim);

    write_with_resize(buf, size, offset, "%" OSSTEXT_PREFIX_FORMAT, strlen(ed->osstext1));
    write_with_resize(buf, size, offset, "%s%c",               ed->osstext1,             delim);

    write_with_resize(buf, size, offset, "%" OSSTEXT_PREFIX_FORMAT, strlen(ed->osstext2));
    write_with_resize(buf, size, offset, "%s%c",               ed->osstext2,             delim);

    write_with_resize(buf, size, offset, "%" STAT_ino "%c",    work->pinode,             delim);
    write_with_resize(buf, size, offset, "\n");

    return *offset - orig_offset;
}

#define read_prefixed(name, buf, FMT, FMT_LEN)                                      \
    size_t len = 0;                                                                 \
    int chars = 0;                                                                  \
    if ((sscanf(p, "%" FMT "%n", &len, &chars) != 1) ||                             \
        (chars != FMT_LEN)) {                                                       \
        fprintf(stderr, "Error: Bad %s \"%.*s\"\n", name, FMT_LEN, p);              \
        xattrs_cleanup(&ed->xattrs);                                                \
        free(*work);                                                                \
        *work = NULL;                                                               \
        return -1;                                                                  \
    }                                                                               \
                                                                                    \
    q += FMT_LEN;                                                                   \
                                                                                    \
    if ((size_t) (end - q) < len) {                                                 \
        fprintf(stderr, "Error: %s length goes past end of line: %zu (max: %td)\n", \
                name, len, end - q);                                                \
        xattrs_cleanup(&ed->xattrs);                                                \
        free(*work);                                                                \
        *work = NULL;                                                               \
        return -1;                                                                  \
    }                                                                               \
                                                                                    \
    SNFORMAT_S(buf, sizeof(buf), 1,                                                 \
               q, len);                                                             \
    q += len;                                                                       \
                                                                                    \
    if (*q != delim) {                                                              \
        fprintf(stderr, "Error: %s len %zu (%" FMT ") does not end at delimiter\n", \
                name, len, len);                                                    \
        xattrs_cleanup(&ed->xattrs);                                                \
        free(*work);                                                                \
        *work = NULL;                                                               \
        return -1;                                                                  \
    }                                                                               \
                                                                                    \
    q++;

int linetowork(char *line, const size_t len, const char delim,
               struct work **work, struct entry_data *ed, const int old_format) {
    if (!line || !work || !ed) {
        return -1;
    }

    const char *end = line + len;

    char *p = line;
    char *q = NULL;

    struct work *new_work = NULL;
    *work = NULL;

    if (old_format) {
        q = split(p, &delim, 1, end);

        new_work = new_work_with_name(NULL, 0, p, q - p - 1);
    }
    else {
        size_t name_len = 0;
        int chars = 0;
        if ((sscanf(p, "%" PATH_PREFIX_FORMAT "%n", &name_len, &chars) != 1) ||
            (chars != PATH_PREFIX_LEN)) {
            fprintf(stderr, "Error: Bad name len \"%.*s\"\n", PATH_PREFIX_LEN, p);
            return -1;
        }
        q = p + PATH_PREFIX_LEN;

        /* too long */
        if (name_len > len) {
            fprintf(stderr, "Error: Name len %zu (%" PATH_PREFIX_FORMAT ") too long (line length is %zu)\n",
                    name_len, name_len, len);
            return -1;
        }

        new_work = new_work_with_name(NULL, 0, q, name_len);
        q += name_len;

        /* not at delimiter */
        if (*q != delim) {
            fprintf(stderr, "Error: Name len %zu (%" PATH_PREFIX_FORMAT ") does not end at delimiter\n",
                    name_len, name_len);
            free(new_work);
            return -1;
        }

        /* end on type */
        q++;
    }

    *work = new_work;

    p = q; q = split(p, &delim, 1, end); ed->type = *p;

    if (ed->type == 'e') {
        return 0;
    }

    /* Traces written before dev was added do not carry it; --old-trace-format
       says so, and st_dev is left 0. */
    if (!old_format) {
        p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_dev, &new_work->statuso.st_dev);
    }

    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_ino,    &new_work->statuso.st_ino);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_mode,   &new_work->statuso.st_mode);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_nlink,  &new_work->statuso.st_nlink);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_uid,    &new_work->statuso.st_uid);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_gid,    &new_work->statuso.st_gid);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_size,   &new_work->statuso.st_size);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_bsize,  &new_work->statuso.st_blksize);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%" STAT_blocks, &new_work->statuso.st_blocks);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%ld",           &new_work->statuso.st_atime);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%ld",           &new_work->statuso.st_mtime);
    p = q; q = split(p, &delim, 1, end); sscanf(p, "%ld",           &new_work->statuso.st_ctime);

    p = q;
    if (old_format) {
        q = split(p, &delim, 1, end); SNFORMAT_S(ed->linkname, sizeof(ed->linkname), 1, p, q - p - 1);
    }
    else {
        read_prefixed("linkname", ed->linkname, PATH_PREFIX_FORMAT, PATH_PREFIX_LEN);
    }

    p = q;
    if (old_format) {
        q = split(p, &delim, 1, end);
        q = xattrs_from_line(p, q - 1, &ed->xattrs, XATTRDELIM, 1);
    }
    else {
        q = xattrs_from_line(p, end,   &ed->xattrs, XATTRDELIM, 0);
    }

    if (!q) {
        free(new_work);
        *work = NULL;
        return -1;
    }

    /* xattrs_from_line returns delimiter, not start of next value */
    q++;

    p = q; q = split(p, &delim, 1, end); sscanf(p, "%ld", &new_work->crtime);
    p = q; q = split(p, &delim, 1, end); ed->ossint1 = atol(p);
    p = q; q = split(p, &delim, 1, end); ed->ossint2 = atol(p);
    p = q; q = split(p, &delim, 1, end); ed->ossint3 = atol(p);
    p = q; q = split(p, &delim, 1, end); ed->ossint4 = atol(p);

    p = q;
    if (old_format) {
        q = split(p, &delim, 1, end); SNFORMAT_S(ed->osstext1, sizeof(ed->osstext1), 1, p, q - p - 1);
    }
    else {
        read_prefixed("osstext1", ed->osstext1, OSSTEXT_PREFIX_FORMAT, OSSTEXT_PREFIX_LEN);
    }

    p = q;
    if (old_format) {
        q = split(p, &delim, 1, end); SNFORMAT_S(ed->osstext2, sizeof(ed->osstext2), 1, p, q - p - 1);
    }
    else {
        read_prefixed("osstext2", ed->osstext2, OSSTEXT_PREFIX_FORMAT, OSSTEXT_PREFIX_LEN);
    }

    p = q; split(p, &delim, 1, end); new_work->pinode = atol(p);

    new_work->basename_len = new_work->name_len - trailing_match_index(new_work->name, new_work->name_len, "/", 1);

    return 0;
}

int *open_traces(char **trace_names, size_t trace_count) {
    int *traces = (int *) calloc(trace_count, sizeof(int));
    if (traces) {
        if (strncmp("-", trace_names[0], strlen(trace_names[0]) + 1) == 0) {
            for (size_t i = 0; i < trace_count; i++) {
                traces[i] = STDIN_FILENO;
            }
            return traces;
        }

        for (size_t i = 0; i < trace_count; i++) {
            traces[i] = secure_openat(AT_FDCWD, trace_names[i], O_RDONLY, 0);
            if (traces[i] < 0) {
                const int err = errno;
                fprintf(stderr, "Could not open \"%s\": %s (%d)\n", trace_names[i], strerror(err), err);
                close_traces(traces, i);
                return NULL;
            }
        }
    }

    return traces;
}

void close_traces(int *traces, size_t trace_count) {
    for (size_t i = 0; i < trace_count; i++) {
        if (traces[i] != STDIN_FILENO) {
            close(traces[i]);
        }
    }
    free(traces);
}

struct row *row_init(const int trace, const size_t first_delim, char *line,
                     const size_t len, const long offset) {
    struct row *row = calloc(1, sizeof(struct row));
    row->trace = trace;
    row->first_delim = first_delim;
    row->line = line; /* takes ownership of line */
    row->len = len;
    row->offset = offset;
    row->entries = 0;
    sll_init(&row->entry_lines);
    return row;
}

#ifdef QPTPOOL_SWAP
static int row_serialize_and_free(const int fd, QPTPool_f func, void *work, size_t *size) {
    struct row *row = (struct row *) work;
    if ((write_size(fd, &func, sizeof(func)) != sizeof(func)) ||
        (write_size(fd, row, sizeof(*row)) != sizeof(*row)) ||
        (write_size(fd, row->line, row->len) != (ssize_t) row->len)) {
        return 1;
    }

    *size += sizeof(func) + sizeof(*row) + row->len;

    row_destroy(&row);

    return 0;
}

static int row_alloc_and_deserialize(const int fd, QPTPool_f *func, void **work) {
    struct row *row = malloc(sizeof(*row));
    if ((read_size(fd, (void *) (uintptr_t) func, sizeof(*func)) != sizeof(*func)) ||
        (read_size(fd, row, sizeof(*row)) != sizeof(*row))) {
        free(row);
        return 1;
    }

    row->line = malloc(row->len);
    if (read_size(fd, row->line, row->len) != (ssize_t) row->len) {
        row_destroy(&row);
        return 1;
    }

    *work = row;

    return 0;
}
#endif

void row_destroy(struct row **ref) {
    /* Not checking arguments */

    struct row *row = *ref;
    sll_destroy(&row->entry_lines, str_free_void);
    free(row->line);
    free(row);

    *ref = NULL;
}

static void scout_end_print(struct TraceStats *stats) {
    fprintf(stderr, "Scouts took %.2Lf seconds (%.2Lf seconds aggregated)\n",
            sec(nsec(&stats->time)), sec(stats->thread_time));
    fprintf(stderr, "Dirs:                %zu (%zu empty)\n",
            stats->dirs, stats->empty);
    fprintf(stderr, "Files:               %zu\n",
            stats->files);
    fprintf(stderr, "Total:               %zu\n",
            stats->files + stats->dirs);
    fprintf(stderr, "\n");
}

static void find_first_delim(char *line, const size_t len,
                             const char delim, const int old_format,
                             char **first_delim, int *delim_mismatch) {
    /* find a delimiter */
    if (old_format) {
        *first_delim = memchr(line, delim, len);
        *delim_mismatch = !first_delim;
    }
    else {
        size_t first_len = 0;
        int chars = 0;
        if ((sscanf(line, "%" PATH_PREFIX_FORMAT "%n", &first_len, &chars) != 1) ||
            (chars != PATH_PREFIX_LEN)) {
            fprintf(stderr, "First entry has a bad length \"%.*s\"\n", PATH_PREFIX_LEN, line);
            *first_delim = NULL;
            *delim_mismatch = 0;
            return;
        }

        if (first_len > (len - PATH_PREFIX_LEN)) {
            fprintf(stderr, "First entry length is too long %zu (\"%.*s\")\n",
                    first_len, PATH_PREFIX_LEN, line);
            *first_delim = NULL;
            *delim_mismatch = 0;
            return;
        }

        *first_delim = line + PATH_PREFIX_LEN + first_len;
        *delim_mismatch = (**first_delim != delim);
    }
}

/* Read ahead to figure out where files under directories start */
int scout_trace(QPTPool_ctx_t *ctx, void *data) {
    struct start_end scouting;
    clock_gettime(CLOCK_MONOTONIC, &scouting.start);

    /* skip argument checking */
    struct ScoutTraceArgs *sta = (struct ScoutTraceArgs *) data;

    int rc = 0;

    size_t file_count = 0;
    size_t dir_count = 0;
    size_t empty = 0;
    size_t external = 0;

    char *first_delim = NULL;
    int delim_mismatch = 0;

    /*
     * keep current directory while finding next directory
     * in order to find out whether or not the current
     * directory has files in it
     */

    char *line = NULL;
    size_t size = 0;
    ssize_t len = 0;
    off_t offset = sta->tr.start;

    if (offset > sta->tr.end) {
        fprintf(stderr, "Bad offset: %jd (end: %jd)\n", (intmax_t) offset, (intmax_t) sta->tr.end);
        rc = 1;
        goto done;
    }

    /* bad read (error) or empty trace (not an error) */
    if ((offset < sta->tr.end) &&
        (len = getline_fd_seekable(&line, &size, sta->tr.fd, &offset, GETLINE_DEFAULT_SIZE)) < 1) {
        if (offset != 0) {
            fprintf(stderr, "Could not get the first line of trace \"%s\"\n", sta->tracename);
            rc = 1;
        }
        goto done;
    }

    find_first_delim(line, len,
                     sta->delim, sta->old_format,
                     &first_delim, &delim_mismatch);

    if (!first_delim) {
        rc = 1;
        goto done;
    }

    if (delim_mismatch) {
        fprintf(stderr, "Could not find the specified delimiter in \"%s\"\n", sta->tracename);
        rc = 1;
        goto done;
    }

    /* make sure the first line is a directory */
    if (first_delim[1] != 'd') {
        fprintf(stderr, "First line of \"%s\" is not a directory\n", sta->tracename);
        rc = 1;
        goto done;
    }

    struct row *work = row_init(sta->tr.fd, first_delim - line, line, len, offset);

    /* don't free line - the pointer is now owned by work */

    /* have getline allocate a new buffer */
    line = NULL;
    size = 0;
    len = 0;
    while ((offset < sta->tr.end) &&
           (len = getline_fd_seekable(&line, &size, sta->tr.fd, &offset, GETLINE_DEFAULT_SIZE)) > -1) {
        /* empty line */
        if (len == 0) {
            continue;
        }

        find_first_delim(line, len,
                         sta->delim, sta->old_format,
                         &first_delim, &delim_mismatch);

        /*
         * if got bad line, have to stop here or else processdir will
         * not know where this directory ends and will try to parse
         * bad line
         */
        if (!first_delim) {
            row_destroy(&work);
            rc = 1;
            goto done;
        }

        if (delim_mismatch) {
            row_destroy(&work);
            fprintf(stderr, "Scout encountered bad line ending at \"%s\" offset %jd\n",
                    sta->tracename, (intmax_t) offset);
            rc = 1;
            goto done;
        }

        /* push directories onto queues */
        if (first_delim[1] == 'd') {
            dir_count++;

            /*
             * external dbs do not contribue to entry count, but are
             * needed to loop correctly when processing directory
             */
            empty += !work->entries;
            work->entries += external;
            external = 0;

            /* put the previous work on the queue */
            #ifdef QPTPOOL_SWAP
            QPTPool_enqueue_swappable(ctx, sta->processdir, work,
                                      row_serialize_and_free, row_alloc_and_deserialize);
            #else
            QPTPool_enqueue(ctx, sta->processdir, work);
            #endif

            /* put the current line into a new work item */
            work = row_init(sta->tr.fd, first_delim - line, line, len, offset);

            /* have getline allocate a new buffer */
            line = NULL;
            size = 0;
            len = 0;
        }
        /* ignore non-directories */
        else {
            if (first_delim[1] == 'e') {
                external++;
            }
            else {
                work->entries++;
                file_count++;
            }

            /* don't clean up line (unnecessary free) - reuse in next loop */
        }
    }

    /* handle the last work item */
    if (len < -1) {
        row_destroy(&work);
        rc = 1;
        goto done;
    }

    dir_count++;
    /* external dbs do not contribute to entry count, but are needed to loop correctly when processing directory */
    empty += !work->entries;
    work->entries += external;

    #ifdef QPTPOOL_SWAP
    QPTPool_enqueue_swappable(ctx, sta->processdir, work,
                              row_serialize_and_free, row_alloc_and_deserialize);
    #else
    QPTPool_enqueue(ctx, sta->processdir, work);
    #endif

  done:
    free(line);

    clock_gettime(CLOCK_MONOTONIC, &scouting.end);

    pthread_mutex_lock(sta->stats->mutex);
    sta->stats->thread_time += nsec(&scouting);
    sta->stats->files       += file_count;
    sta->stats->dirs        += dir_count;
    sta->stats->empty       += empty;

    sta->stats->remaining--;

    /* print here to print as early as possible instead of after thread pool completes */
    if (sta->stats->remaining == 0) {
        clock_gettime(CLOCK_MONOTONIC, &sta->stats->time.end);
        scout_end_print(sta->stats);
    }
    pthread_mutex_unlock(sta->stats->mutex);

    if (sta->free) {
        sta->free(sta);
    }

    return rc;
}

/*
 * Find end of current chunk/stanza
 * Return:
 *     -1 - error
 *      0 - found end
 *      1 - end of file
 */
static int find_stanza_end(const int fd, off_t *end, void *args) {
    /* Not checking arguments */

    struct ScoutTraceArgs *sta = (struct ScoutTraceArgs *) args;

    char *line = NULL;
    size_t size = 0;
    ssize_t len = 0;

    /*
     * drop first line - assume started in middle of line, and
     * can't be sure if first delimiter found is actually
     * separator for first and second columns
     *
     * errors are ignored
     */
    getline_fd_seekable(&line, &size, fd, end, GETLINE_DEFAULT_SIZE);

    while (1) {
        const off_t before_read = *end;

        len = getline_fd_seekable(&line, &size, fd, end, GETLINE_DEFAULT_SIZE);

        if (len < 1) {
            free(line);
            return -!!len;
        }

        char *first_delim = NULL;
        int delim_mismatch = 0;
        find_first_delim(line, len,
                         sta->delim, sta->old_format,
                         &first_delim, &delim_mismatch);

        /* no delimiter */
        if (!first_delim) {
            free(line);
            return -1;
        }

        if (delim_mismatch) {
            fprintf(stderr, "Error: Line at offset %jd does not have a delimiter\n", (intmax_t) before_read);
            free(line);
            return -1;
        }

        if (first_delim[1] == 'd') {
            *end = before_read;
            free(line);
            return 0;
        }
    }

    return -1;
}

/*
 * generic file splitting function
 *
 * chunk ranges are placed into the final input argument
 */
static ssize_t split_file(const char *name, const int fd, const size_t max_parts,
                          int (*find_end)(const int fd, off_t *end, void *args), void *end_args,
                          void *(*fill)(struct TraceRange *tr, void *args), void *fill_args,
                          sll_t *chunks) {
    struct stat st;
    if (fstat(fd, &st) != 0) {
        const int err = errno;
        fprintf(stderr, "Error: Could not fstat %s: %s (%d)\n",
                name, strerror(err), err);
        return -1;
    }

    const off_t starting_offset = lseek(fd, 0, SEEK_CUR);
    st.st_size -= starting_offset;

    /* approximate number of bytes per chunk */
    const size_t jump = (st.st_size / max_parts) + !!(st.st_size % max_parts);

    off_t start = starting_offset;
    off_t end = start + jump;

    const size_t start_size = sll_get_size(chunks);

    while ((start < st.st_size) &&
           (find_end(fd, &end, end_args) == 0)) {
        struct TraceRange tr = {
            .fd = fd,
            .start = start,
            .end = end,
        };

        /*
         * allocate a user struct with the range filled in
         *
         * have to do this here to avoid allocating tr and to
         * be able to keep track of the correct user struct
         */
        void *filled = fill(&tr, fill_args);
        sll_push_back(chunks, filled);

        /* jump to next chunk */
        start = end;
        end += jump;
    }

    /* need this because last chunk will error out of loop */
    if (start < st.st_size) {
        struct TraceRange tr = {
            .fd = fd,
            .start = start,
            .end = st.st_size,
        };

        void *filled = fill(&tr, fill_args);
        sll_push_back(chunks, filled);
    }

    return sll_get_size(chunks) - start_size;
}

static void *fill_scout_args(struct TraceRange *tr, void *args) {
    struct ScoutTraceArgs *ret = malloc(sizeof(*ret));
    memcpy(ret, args, sizeof(*ret));
    ret->tr = *tr;
    return ret;
}

size_t enqueue_traces(char **tracenames, int *tracefds, const size_t trace_count,
                      const char delim, const int old_format, const size_t max_parts,
                      QPTPool_ctx_t *ctx, QPTPool_f func,
                      struct TraceStats *stats) {
    memset(stats, 0, sizeof(*stats));
    clock_gettime(CLOCK_MONOTONIC, &stats->time.start);
    stats->mutex = &print_mutex; /* debug.h */

    /*
     * only doing this to be able to keep track of how many chunks
     * there are in total because it is not possible to predict how
     * many chunks there actually are, and we don't want the
     * scout_end_print to print multiple times due to the the counter
     * bouncing up and down
     */
    sll_t chunks;
    sll_init(&chunks);

    /* split the trace files into chunks for parallel processing */
    for (size_t i = 0; i < trace_count; i++) {
        /* copied by fill_scout_args, freed by scout_trace */
        struct ScoutTraceArgs sta = {
            .delim = delim,
            .old_format = old_format,
            .tracename = tracenames[i],
            .tr.fd = tracefds[i],
            .processdir = func,
            .free = free,
            .stats = stats,
        };

        /* chunks are not enqueued just yet */
        const ssize_t rc = split_file(tracenames[i], tracefds[i], max_parts,
                                      find_stanza_end, (void *) &sta,
                                      fill_scout_args, &sta,
                                      &chunks);

        if (rc > 0) {
            stats->remaining += rc;
        }
    }

    const size_t chunk_count = stats->remaining;

    if (chunk_count == 0) {
        clock_gettime(CLOCK_MONOTONIC, &stats->time.end);
        scout_end_print(stats);
    }

    /* now that remaining is stable, enqueue chunks */
    sll_loop(&chunks, node) {
        void *chunk = sll_node_data(node);
        QPTPool_enqueue(ctx, scout_trace, chunk);
    }

    sll_destroy(&chunks, NULL);

    return chunk_count;
}

int scout_stream(QPTPool_ctx_t *ctx, void *data) {
    struct start_end scouting;
    clock_gettime(CLOCK_MONOTONIC, &scouting.start);

    /* skip argument checking */
    struct ScoutTraceArgs *sta = (struct ScoutTraceArgs *) data;

    int rc = 0;

    size_t file_count = 0;
    size_t dir_count = 0;
    size_t empty = 0;
    size_t external = 0;

    char *first_delim = NULL;
    int delim_mismatch = 0;

    struct row *work = NULL;

    /*
     * keep current directory while finding next directory
     * in order to find out whether or not the current
     * directory has files in it
     */

    char *line = NULL;
    size_t size = 0;
    ssize_t len = 0;

    /* bad read (error) or empty trace (not an error) */
    if ((len = getline_fd_stream(&line, &size, sta->tr.fd, GETLINE_DEFAULT_SIZE)) < 1) {
        fprintf(stderr, "Could not get the first line of trace \"%s\"\n", sta->tracename);
        rc = 1;
        goto done;
    }

    find_first_delim(line, len,
                     sta->delim, sta->old_format,
                     &first_delim, &delim_mismatch);
    if (!first_delim) {
        rc = 1;
        goto done;
    }

    if (delim_mismatch) {
        fprintf(stderr, "Could not find the specified delimiter in \"%s\"\n", sta->tracename);
        rc = 1;
        goto done;
    }

    /* make sure the first line is a directory */
    if (first_delim[1] != 'd') {
        fprintf(stderr, "First line of \"%s\" is not a directory\n", sta->tracename);
        rc = 1;
        goto done;
    }

    work = row_init(sta->tr.fd, first_delim - line, line, len, 0);

    /* don't free line - the pointer is now owned by work */

    /* have getline allocate a new buffer */
    line = NULL;
    size = 0;
    len = 0;
    while ((len = getline_fd_stream(&line, &size, sta->tr.fd, GETLINE_DEFAULT_SIZE)) > -1) {
        /* empty line */
        if (len == 0) {
            continue;
        }

        find_first_delim(line, len,
                         sta->delim, sta->old_format,
                         &first_delim, &delim_mismatch);

        /*
         * if got bad line, have to stop here or else processdir will
         * not know where this directory ends and will try to parse
         * bad line
         */
        if (!first_delim) {
            rc = 1;
            goto done;
        }

        if (delim_mismatch) {
            row_destroy(&work);
            fprintf(stderr, "Scout encountered bad line ending at \"%s\"\n",
                    sta->tracename);
            rc = 1;
            goto done;
        }

        /* push directories onto queues */
        if (first_delim[1] == 'd') {
            dir_count++;

            /*
             * external dbs do not contribue to entry count, but are
             * needed to loop correctly when processing directory
             */
            empty += !work->entries;
            work->entries += external;
            external = 0;

            /* put the previous work on the queue */
            #ifdef QPTPOOL_SWAP
            QPTPool_enqueue_swappable(ctx, sta->processdir, work,
                                      row_serialize_and_free, row_alloc_and_deserialize);
            #else
            QPTPool_enqueue(ctx, sta->processdir, work);
            #endif

            /* put the current line into a new work item */
            work = row_init(sta->tr.fd, first_delim - line, line, len, 0);
        }
        /* ignore non-directories */
        else {
            if (first_delim[1] == 'e') {
                external++;
            }
            else {
                work->entries++;
                file_count++;
            }

            str_t *str = str_alloc(len);
            free(str->data);
            str->data = line;

            /* work now owns this line too */
            sll_push_back(&work->entry_lines, str);
        }

        /* have getline allocate a new buffer */
        line = NULL;
        size = 0;
        len = 0;
    }

    /* handle the last work item */
    dir_count++;
    /* external dbs do not contribute to entry count, but are needed to loop correctly when processing directory */
    empty += !work->entries;
    work->entries += external;

    #ifdef QPTPOOL_SWAP
    QPTPool_enqueue_swappable(ctx, sta->processdir, work,
                              row_serialize_and_free, row_alloc_and_deserialize);
    #else
    QPTPool_enqueue(ctx, sta->processdir, work);
    #endif

    work = NULL; /* don't deallocate enqueued work */

  done:
    free(line);
    if (work) {
        free(work->line);
        free(work);
    }

    clock_gettime(CLOCK_MONOTONIC, &scouting.end);

    pthread_mutex_lock(sta->stats->mutex);
    sta->stats->thread_time += nsec(&scouting);
    sta->stats->files       += file_count;
    sta->stats->dirs        += dir_count;
    sta->stats->empty       += empty;

    /* print here to print as early as possible instead of after thread pool completes */
    clock_gettime(CLOCK_MONOTONIC, &sta->stats->time.end);
    scout_end_print(sta->stats);
    pthread_mutex_unlock(sta->stats->mutex);

    if (sta->free) {
        sta->free(sta);
    }

    return rc;
}
