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



#include <cstdio>
#include <cstring>
#include <string>

#include <gtest/gtest.h>
#include <sqlite3.h>

#include "print.h"

static void print_parallel_mutex_actual(pthread_mutex_t *mutex) {
    const std::string A   = "A";
    const std::string BC  = "BC";
    const std::string D   = "D";
    const std::string SEP = "|";
    const std::string NL  = "\n";

    const char *DATA[] = {
        A.c_str(),
        BC.c_str(),
        D.c_str(),
        nullptr,
        nullptr,
    };

    const std::string ABC  = A + NL + BC + NL;
    const std::string ABCD = ABC + D + NL;
    const std::size_t OUTPUTBUFFER_CAP = A.size() + NL.size();

    struct OutputBuffer ob;
    EXPECT_EQ(OutputBuffer_init(&ob, OUTPUTBUFFER_CAP), &ob);

    const std::size_t buf_size = ABCD.size() + SEP.size() + 2;
    char *buf = new char[buf_size]();
    FILE *file = fmemopen(buf, buf_size, "w+b");
    ASSERT_NE(file, nullptr);

    PrintArgs pa;
    pa.output_buffer = &ob;
    pa.delim = SEP[0];
    pa.newline = '\n';
    pa.mutex = mutex;
    pa.outfile = file;
    pa.rows = 0;
    pa.types = nullptr;
    pa.suppress_newline = 0;

    // A\n is buffered in OutputBuffer and takes up all available space
    {
        EXPECT_EQ(print_parallel(&pa, 1, (char **) DATA, nullptr), 0);
        EXPECT_EQ(ob.filled, ob.capacity);
        EXPECT_EQ(pa.rows, (std::size_t) 1);
        EXPECT_EQ(fflush(file), 0);

        EXPECT_EQ(strlen(buf), (std::size_t) 0);
    }

    // BC\n is too large, so A\n and BC\n both get flushed
    {
        EXPECT_EQ(print_parallel(&pa, 1, (char **) DATA + 1, nullptr), 0);
        EXPECT_EQ(ob.filled, (std::size_t) 0);
        EXPECT_EQ(fflush(file), 0);
        EXPECT_EQ(pa.rows, (std::size_t) 2);
        EXPECT_EQ(strlen(buf), ABC.size());
        EXPECT_STREQ(buf, ABC.c_str());
    }

    // D\n is buffered in OutputBuffer
    {
        EXPECT_EQ(print_parallel(&pa, 1, (char **) DATA + 2, nullptr), 0);
        EXPECT_EQ(ob.filled, ob.capacity);
        EXPECT_EQ(fflush(file), 0);
        EXPECT_EQ(pa.rows, (std::size_t) 3);
        EXPECT_EQ(strlen(buf), ABC.size());
        EXPECT_STREQ(buf, ABC.c_str());
    }

    // force the OutputBuffer to flush to get D\n
    {
        EXPECT_EQ(OutputBuffer_flush(&ob, file), D.size() + NL.size());
        EXPECT_EQ(fflush(file), 0);
        EXPECT_EQ(pa.rows, (std::size_t) 3);
        EXPECT_EQ(strlen(buf), ABCD.size());
        EXPECT_STREQ(buf, ABCD.c_str());
    }

    // \n is buffered
    {
        EXPECT_EQ(print_parallel(&pa, 1, (char **) DATA + 3, nullptr), 0);
        EXPECT_EQ(ob.filled, NL.size());
        EXPECT_EQ(OutputBuffer_flush(&ob, file), NL.size());
        EXPECT_EQ(fflush(file), 0);
        EXPECT_EQ(pa.rows, (std::size_t) 4);
        EXPECT_STREQ(buf, (ABCD + "\n").c_str());
    }

    // print all data as one row, which is too big for the buffer, so it gets flushed immediately
    {
        const std::string ROW = A + SEP + BC + SEP + D + SEP + SEP + NL; // final separator is for NULL data column, not line end

        EXPECT_EQ(ob.filled, (std::size_t) 0);

        // reset file
        EXPECT_EQ(fseek(file, 0, SEEK_SET), 0);
        memset(buf, 0, buf_size);

        EXPECT_EQ(print_parallel(&pa, sizeof(DATA) / sizeof(DATA[0]), (char **) DATA, nullptr), 0);
        EXPECT_EQ(ob.filled, (std::size_t) 0);
        EXPECT_EQ(fflush(file), 0);
        EXPECT_EQ(pa.rows, (std::size_t) 5);
        EXPECT_EQ(memcmp(buf, ROW.c_str(), ROW.size()), 0);
    }

    fclose(file);
    delete [] buf;
    OutputBuffer_destroy(&ob);
}

TEST(print_parallel, mutex) {
    pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
    print_parallel_mutex_actual(&mutex);
    print_parallel_mutex_actual(nullptr);
}

enum UseLen {
    USE_LEN_NO,
    USE_LEN_EXACT,
    USE_LEN_EXTRA,
};

static void print_parallel_tlv_actual(const UseLen use_len) {
    const std::string INTEGER = "1";
    const std::string FLOAT   = "1.0";
    const std::string TEXT    = "text";
    const std::string BLOB    = "blob";
    const std::string NULL_   = "NULL";
    const std::string DATE    = "date";

    const char *DATA[] = {
        INTEGER.c_str(),
        FLOAT.c_str(),
        TEXT.c_str(),
        BLOB.c_str(),
        NULL_.c_str(),
        DATE.c_str(),
    };

    const std::size_t COL_COUNT = sizeof(DATA) / sizeof(DATA[0]);

    const int TYPES[] = {
        SQLITE_INTEGER,
        SQLITE_FLOAT,
        SQLITE_TEXT,
        SQLITE_BLOB,
        SQLITE_NULL,
        0,
    };

    const std::size_t total_len =
        TLV_ROW_LEN_LEN +              // row length
        TLV_COL_COUNT_LEN +            // number of columns
        INTEGER.size() + FLOAT.size() + TEXT.size() +
        BLOB.size() + NULL_.size() + DATE.size() +
        COL_COUNT +                    // 1 octet types
        COL_COUNT +                    // 1 octet length of lengths
        COL_COUNT                      // 1 hex digit lengths (for this particular test)
        ;

    size_t obuf_size = 0;              // how much to allocate now
    size_t obuf_filled = 0;            // how much of obuf will be filled after the write
    switch (use_len) {
        case USE_LEN_NO:
            obuf_size = 1;             // deliberately under allocate to flush immediately
            obuf_filled = 0;
            break;
        case USE_LEN_EXACT:
            obuf_size = total_len;     // allocate exactly how much is needed - will flush immediately because print_parallel checks for 1 extra space, thus making this an under allocation
            obuf_filled = 0;
            break;
        case USE_LEN_EXTRA:
            obuf_size = total_len + 1; // allocate one space more, allowing for snprintf to write correctly when last column's length is 0
            obuf_filled = total_len;
            break;
    }

    struct OutputBuffer ob;
    EXPECT_EQ(OutputBuffer_init(&ob, obuf_size), &ob);

    char *buf = new char[total_len + 1]();
    FILE *file = fmemopen(buf, total_len + 1, "w+b");
    ASSERT_NE(file, nullptr);

    PrintArgs pa;
    pa.output_buffer = &ob;
    pa.delim = '|';                 // ignored
    pa.newline = '\n';              // ignored
    pa.mutex = nullptr;
    pa.outfile = file;
    pa.rows = 0;
    pa.types = TYPES;
    pa.suppress_newline = 1;        // not necessary, but setting to 1 to cover unusual case

    EXPECT_EQ(print_parallel(&pa, COL_COUNT, (char **) DATA, nullptr), 0);
    EXPECT_EQ(ob.filled, obuf_filled);
    EXPECT_EQ(OutputBuffer_flush(&ob, file), obuf_filled);
    EXPECT_EQ(fflush(file), 0);
    EXPECT_EQ(pa.rows, (std::size_t) 1);

    char *curr = buf;

    // row length
    std::size_t row_len = 0;
    EXPECT_EQ(sscanf(curr, TLV_ROW_LEN_READ_FMT, &row_len), 1);
    EXPECT_EQ(row_len, total_len);
    curr += TLV_ROW_LEN_LEN;

    // column count
    int col_count = 0;
    EXPECT_EQ(sscanf(curr, TLV_COL_COUNT_READ_FMT, (unsigned int *) &col_count), 1);
    EXPECT_EQ((std::size_t) col_count, COL_COUNT);
    curr += TLV_COL_COUNT_LEN;

    for (std::size_t i = 0; i < COL_COUNT; i++) {
        // type
        const char type = *curr - '0';
        EXPECT_EQ(type, (char) TYPES[i]);
        curr++;

        // length of length
        const char len_of_len = *curr - '0';
        curr++;

        curr += len_of_len;
        const char restore = *curr;
        *curr = '\0';
        curr -= len_of_len;

        // length
        std::size_t len = 0;
        EXPECT_EQ(sscanf(curr, TLV_COL_LEN_READ_FMT, &len), 1);
        curr += len_of_len;

        *curr = restore;

        // value
        EXPECT_EQ(len, strlen(DATA[i]));
        EXPECT_EQ(std::string(curr, len), DATA[i]);
        curr += len;
    }

    EXPECT_EQ((std::size_t) (curr - buf), row_len);

    fclose(file);
    delete [] buf;
    OutputBuffer_destroy(&ob);
}

TEST(print_parallel, tlv) {
    print_parallel_tlv_actual(USE_LEN_NO);
    print_parallel_tlv_actual(USE_LEN_EXACT);
    print_parallel_tlv_actual(USE_LEN_EXTRA);
}

static void print_uncached_test(const char **data, const std::size_t count,
                                const std::size_t len, const bool lock,
                                const bool suppress_newline) {
    // length of printed data + NULL terminator
    const std::size_t size = len + !suppress_newline + 1;
    char *buf = new char[size]();
    FILE *file = fmemopen(buf, size, "w+b");
    ASSERT_NE(file, nullptr);

    pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;

    PrintArgs pa;
    pa.output_buffer = nullptr;
    pa.delim = '|';
    pa.newline = '\n';
    pa.mutex = lock?&mutex:nullptr;
    pa.outfile = file;
    pa.rows = 0;
    pa.types = nullptr;
    pa.suppress_newline = suppress_newline;

    EXPECT_EQ(print_uncached(&pa, count, (char **) data, nullptr), 0);

    EXPECT_EQ(pa.rows, (std::size_t) 1);

    fclose(file);
    delete [] buf;
}

TEST(print, uncached) {
    for (bool lock : {false, true}) {
        for (bool suppress_newline : {false, true}) {
            {
                const char *data[] = {"abcd", "efgh"};
                const std::size_t len = 4 + 1 + 4;
                print_uncached_test(data, 2, len, lock, suppress_newline);
            }
            {
                const char *data[] = {nullptr, nullptr};
                const std::size_t len = 1;
                print_uncached_test(data, 2, len, lock, suppress_newline);
            }
        }
    }
}
