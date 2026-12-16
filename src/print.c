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



#include <inttypes.h>
#include <stdlib.h>
#include <string.h>

#include "print.h"

/* fixed length */
#define TLV_ROW_LEN_WRITE_FMT   "%.8zx"
#define TLV_COL_COUNT_WRITE_FMT "%.4x"

/* dynamic length */
#define TLV_SIZE_WRITE_FMT "%zx"

static char len_of_len(size_t len) {
    len >>= 4;
    char c = 1; /* even if length is 0, there is still 1 digit */

    while ((c < 8) && /* max hex digits - if more are needed, there is too much data (https://www.sqlite.org/limits.html#max_length) */
           len) {
        c++;
        len >>= 4;
    }

    return c; /* add '0' to this later */
}

int print_parallel(void *args, int count, char **data, char **columns) {
    (void) columns;

    PrintArgs_t *print = (PrintArgs_t *) args;
    struct OutputBuffer *ob = print->output_buffer;
    const int *types = print->types;

    size_t *lens = malloc(count * sizeof(size_t));
    char *len_of_lens = NULL;
    if (types) {
        len_of_lens = malloc(count * sizeof(char));
    }

    size_t row_len = 0;
    for (int i = 0; i < count; i++) {
        lens[i] = 0;
        if (data[i]) {
            lens[i] = strlen(data[i]);
            row_len += lens[i];
        }

        if (types) {
            len_of_lens[i] = len_of_len(lens[i]);
            row_len += sizeof(char);                  /* type */
            row_len += sizeof(char) + len_of_lens[i]; /* length */
        }
    }

    if (types) {
        /* TLV output is prefixed with the row length (including itself) and the column count */
        row_len += TLV_ROW_LEN_LEN;
        row_len += TLV_COL_COUNT_LEN;
    }
    else {
        row_len += count - 1; /* one delimiter per column except last column */

        if (!print->suppress_newline) {
           row_len++;
        }
    }

    /* if a row cannot fit the buffer for whatever reason, flush the existing buffer */
    if ((ob->capacity - ob->filled) < (row_len + !!types)) {
        if (print->mutex) {
            pthread_mutex_lock(print->mutex);
        }
        OutputBuffer_flush(ob, print->outfile);
        if (print->mutex) {
            pthread_mutex_unlock(print->mutex);
        }
    }

    const int last = count - 1;

    /* if the row is larger than the entire buffer, flush this row */
    if (ob->capacity < (row_len + !!types)) {
        /* the existing buffer will have been flushed a few lines ago, maintaining output order */
        if (print->mutex) {
            pthread_mutex_lock(print->mutex);
        }

        if (types) {
            /* write total row length */
            fprintf(print->outfile, TLV_ROW_LEN_WRITE_FMT, row_len);

            /* write column count */
            fprintf(print->outfile, TLV_COL_COUNT_WRITE_FMT, (unsigned int) count);
        }

        for (int i = 0; i < last; i++) {
            if (types) {
                /* write column type */
                const char col_type = types[i] + '0';
                fwrite(&col_type, sizeof(char), sizeof(col_type), print->outfile);

                /* write length of column length */
                const char col_len_of_len = len_of_lens[i] + '0';
                fwrite(&col_len_of_len, sizeof(char), sizeof(col_len_of_len), print->outfile);

                /* write column length */
                fprintf(print->outfile, TLV_SIZE_WRITE_FMT, lens[i]);
            }

            if (data[i]) {
                fwrite(data[i], sizeof(char), lens[i], print->outfile);
            }

            if (!types) {
                fwrite(&print->delim, sizeof(char), 1, print->outfile);
            }
        }

        /* print last column with no follow up delimiter */

        if (types) {
            /* last column type */
            const char col_type = types[last] + '0';
            fwrite(&col_type, sizeof(char), sizeof(col_type), print->outfile);

            /* length of last column length */
            const char col_len_of_len = len_of_lens[last] + '0';
            fwrite(&col_len_of_len, sizeof(char), sizeof(col_len_of_len), print->outfile);

            /* last column length */
            fprintf(print->outfile, TLV_SIZE_WRITE_FMT, lens[last]);
        }

        if (data[last]) {
            fwrite(data[last], sizeof(char), lens[last], print->outfile);
        }

        if (!types && !print->suppress_newline) {
            fwrite(&print->newline, sizeof(char), 1, print->outfile);
        }

        ob->count++;
        if (print->mutex) {
            pthread_mutex_unlock(print->mutex);
        }
    }
    /* otherwise, the row can fit into the buffer, so buffer it */
    /* if the old data + this row cannot fit the buffer, works since old data has been flushed */
    /* if the old data + this row fit the buffer, old data was not flushed, but no issue */
    else {
        char *buf = ob->buf;
        size_t filled = ob->filled;

        if (types) {
            /* write row length */
            snprintf(&buf[filled], ob->capacity - filled, TLV_ROW_LEN_WRITE_FMT, row_len);
            filled += TLV_ROW_LEN_LEN;

            /* write column count */
            snprintf(&buf[filled], ob->capacity - filled, TLV_COL_COUNT_WRITE_FMT, (unsigned int) count);
            filled += TLV_COL_COUNT_LEN;
        }

        for (int i = 0; i < last; i++) {
            if (types) {
                /* write column type */
                buf[filled] = types[i] + '0';
                filled++;

                /* write length of column length */
                buf[filled] = len_of_lens[i] + '0';
                filled++;

                /* write column length */
                snprintf(&buf[filled], ob->capacity - filled, TLV_SIZE_WRITE_FMT, lens[i]);
                filled += len_of_lens[i];
            }

            if (data[i]) {
                memcpy(&buf[filled], data[i], lens[i]);
                filled += lens[i];
            }

            if (!types) {
                buf[filled] = print->delim;
                filled++;
            }
        }

        /* print last column with no follow up delimiter */

        if (types) {
            /* last column type */
            buf[filled] = types[last] + '0';
            filled++;

            /* write length of last column length */
            buf[filled] = len_of_lens[last] + '0';
            filled++;

            /* last column length */
            snprintf(&buf[filled], ob->capacity - filled, TLV_SIZE_WRITE_FMT, lens[last]);
            filled += len_of_lens[last];
        }

        if (data[last]) {
            memcpy(&buf[filled], data[last], lens[last]);
            filled += lens[last];
        }

        if (!types && !print->suppress_newline) {
            /* replace final delimiter with newline */
            buf[filled] = print->newline;
            filled++;
       }

        ob->filled = filled;
        ob->count++;
    }

    free(len_of_lens);
    free(lens);

    print->rows++;

    return 0;
}

int print_uncached(void *args, int count, char **data, char **columns) {
    (void) columns;

    PrintArgs_t *print = (PrintArgs_t *) args;

    count--; /* last column does not get delimiter */

    if (print->mutex) {
        pthread_mutex_lock(print->mutex);
    }

    for (int i = 0; i < count; i++ ) {
        if (data[i]) {
            fprintf(print->outfile, "%s", data[i]);
        }
        fprintf(print->outfile, "%c", print->delim);
    }

    if (data[count]) {
        fprintf(print->outfile, "%s", data[count]);
    }
    if (!print->suppress_newline) {
        fprintf(print->outfile, "%c", print->newline);
    }

    if (print->mutex) {
        pthread_mutex_unlock(print->mutex);
    }

    print->rows++;

    return 0;
}
