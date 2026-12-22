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



#include <atomic>
#include <inttypes.h>
#include <mutex>
#include <sys/resource.h>
#include <thread>

#include <gtest/gtest.h>

#include "QueuePerThreadPool.h"
#include "utils.h"

static const     std::size_t THREADS = 5;
static constexpr std::size_t WORK_COUNT = 2 * THREADS + 1;

#define setup_pool(nthreads, args)                                      \
    QPTPool_ctx_t *ctx = QPTPool_init(nthreads, args);                  \
    ASSERT_NE(ctx, nullptr);                                            \
    /* don't bother cleaning up */                                      \
    ASSERT_EQ(QPTPool_start(ctx), 0)

static int return_data(QPTPool_ctx_t *, void *data) {
    return (int) (uintptr_t) data;
}

static int increment_counter(QPTPool_ctx_t *, void *data) {
    std::atomic_uint64_t *counter = static_cast<std::atomic_uint64_t *>(data);
    (*counter)++;
    return 0;
}

TEST(QueuePerThreadPool, zero_threads) {
    QPTPool_ctx_t *ctx = QPTPool_init(0, nullptr);
    EXPECT_EQ(ctx, nullptr);
    EXPECT_NO_THROW(QPTPool_start(ctx));
    EXPECT_NO_THROW(QPTPool_stop(ctx));
    EXPECT_EQ(QPTPool_threads_started(ctx),    (uint64_t) 0);
    EXPECT_EQ(QPTPool_threads_completed(ctx),  (uint64_t) 0);
    #ifdef QPTPOOL_SWAP
    EXPECT_EQ(QPTPool_work_swapped_count(ctx), (uint64_t) 0);
    EXPECT_EQ(QPTPool_work_swapped_size(ctx),  (std::size_t) 0);
    #endif
    EXPECT_NO_THROW(QPTPool_destroy(ctx));
}

// QPTPool_init followed by QPTPool_destroy - threads are not started
// should not leak memory
TEST(QueuePerThreadPool, no_start_stop) {
    QPTPool_ctx_t *ctx = QPTPool_init(1, nullptr);
    EXPECT_NE(ctx, nullptr);
    QPTPool_destroy(ctx);
}

/* C Standard 6.10.3/C++ Standard 16.3 Macro replacement */
static void *qptpool_init_with_props(const std::size_t threads = -1,
                                     const uint64_t queue_limit = 0) {
    return QPTPool_init_with_props(threads, nullptr, nullptr, nullptr, queue_limit, "", 0, 0, 0);
}

TEST(QueuePreThreadPool, bad_init) {
    EXPECT_EQ(QPTPool_init(-1, nullptr), nullptr);
    EXPECT_EQ(qptpool_init_with_props(), nullptr);
}

TEST(QueuePerThreadPool, bad_start) {
    // already started
    setup_pool(THREADS, nullptr);
    EXPECT_EQ(QPTPool_start(ctx), 1);
    QPTPool_stop(ctx);
    QPTPool_destroy(ctx);
}

// not starting up QPTPool even though there
// is work queued should not leak memory
TEST(QueuePerThreadPool, no_start) {
    void *work = ::operator new(1);

    // not calling QPTPool_stop
    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);

        // the QPTPool should not leak memory
        EXPECT_EQ(QPTPool_enqueue(ctx, nullptr, nullptr), QPTPool_enqueue_WAIT);

        // the QPTPool should not leak memory, but the allocation will leak
        EXPECT_EQ(QPTPool_enqueue(ctx, nullptr, work), QPTPool_enqueue_WAIT);

        QPTPool_destroy(ctx);
    }

    // calling QPTPool_stop
    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);

        // the QPTPool should not leak memory
        EXPECT_EQ(QPTPool_enqueue(ctx, nullptr, nullptr), QPTPool_enqueue_WAIT);

        // the QPTPool should not leak memory, but the allocation will leak
        EXPECT_EQ(QPTPool_enqueue(ctx, nullptr, work), QPTPool_enqueue_WAIT);

        // wait even though start was not called
        // should not cause invalid thread joins
        QPTPool_stop(ctx);

        // calling wait more times does not hurt
        QPTPool_stop(ctx);

        QPTPool_destroy(ctx);
    }

    ::operator delete(work);
}

// start threads without work
TEST(QueuePerThreadPool, no_work) {
    {
        setup_pool(THREADS, nullptr);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }

    // calling wait more times does not hurt
    {
        setup_pool(THREADS, nullptr);
        QPTPool_stop(ctx);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }
}

TEST(QueuePerThreadPool, restart) {
    std::size_t counter = 0;

    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
    ASSERT_NE(ctx, nullptr);

    for (std::size_t i = 0; i < 3; i++) {
        ASSERT_EQ(QPTPool_start(ctx), 0);
        EXPECT_EQ(QPTPool_enqueue(ctx, increment_counter, &counter), QPTPool_enqueue_WAIT);
        QPTPool_stop(ctx);
        EXPECT_EQ(counter, (i + 1));
    }

    QPTPool_destroy(ctx);
}

// push work onto queues from the outside
TEST(QueuePerThreadPool, enqueue_external) {
    std::size_t *values = new std::size_t[WORK_COUNT]();

    struct test_work {
        std::size_t *value;
        std::size_t counter;
    };

    setup_pool(THREADS, nullptr);

    for (std::size_t i = 0; i < WORK_COUNT; i++) {
        struct test_work *work = (struct test_work *) calloc(1, sizeof(struct test_work));
        work->value = &values[i];
        work->counter = i;

        QPTPool_enqueue(ctx,
                        [](QPTPool_ctx_t *, void *data) -> int {
                            struct test_work *work = (struct test_work *) data;
                            *(work->value) = work->counter;
                            free(work);
                            return 0;
                        }, work);
    }

    QPTPool_stop(ctx);

    for (std::size_t i = 0; i < WORK_COUNT; i++) {
        EXPECT_EQ(values[i], i);
    }
    EXPECT_EQ(QPTPool_threads_completed(ctx), WORK_COUNT);

    delete [] values;
    QPTPool_destroy(ctx);
}

struct test_work {
    std::size_t index;
    std::size_t *values;
};

static int recursive(QPTPool_ctx_t *ctx, void *data) {
    struct test_work *work = (struct test_work *) data;
    const std::size_t work_count = * (std::size_t *) QPTPool_get_args_internal(ctx);

    if (work->index >= work_count) {
        free(work);
        return 1;
    }

    work->values[work->index] = work->index;

    struct test_work *next_work = (struct test_work *) calloc(1, sizeof(struct test_work));
    next_work->index = work->index + 1;
    next_work->values = work->values;

    QPTPool_enqueue(ctx, recursive, next_work);
    free(work);

    return 0;
}

// push work onto queues from within the queue function
TEST(QueuePerThreadPool, enqueue_internal) {
    std::size_t *values = new std::size_t[WORK_COUNT]();

    setup_pool(THREADS, (void *) &WORK_COUNT);

    // push only the first piece of work onto the queue
    // the worker function will push more work
    struct test_work *zero = (struct test_work *) calloc(1, sizeof(struct test_work));
    zero->index = 0;
    zero->values = values;

    QPTPool_enqueue(ctx, recursive, zero);
    QPTPool_stop(ctx);

    for (std::size_t i = 0; i < WORK_COUNT; i++) {
        EXPECT_EQ(values[i], i);
    }
    EXPECT_EQ(QPTPool_threads_completed(ctx), WORK_COUNT);

    delete [] values;
    QPTPool_destroy(ctx);
}

#ifdef QPTPOOL_SWAP
TEST(QueuePerThreadPool, generic_serialize_and_free_error) {
    // bad fd
    std::size_t size = 0;
    EXPECT_EQ(QPTPool_generic_serialize_and_free(-1, nullptr, nullptr, 0, &size), 1);
    EXPECT_EQ(size, (std::size_t) 0);
}

TEST(QueuePerThreadPool, generic_alloc_and_deserialize_error) {
    int *src = (int *) malloc(sizeof(int));
    *src = 1234;

    std::size_t size = 0;

    char temp[] = "XXXXXX";
    const int fd = mkstemp(temp);
    ASSERT_GE(fd, -1);

    // good serialize
    ASSERT_EQ(QPTPool_generic_serialize_and_free(fd, nullptr, src, sizeof(*src), &size), 0);
    ASSERT_EQ(size, sizeof(nullptr) + sizeof(sizeof(*src)) + sizeof(*src));

    QPTPool_f func = nullptr;

    // bad fd
    EXPECT_EQ(QPTPool_generic_alloc_and_deserialize(-1, &func, nullptr), 1);
    EXPECT_EQ(func, nullptr);

    // corrupt swap data
    ASSERT_EQ(lseek(fd, sizeof(func), SEEK_SET), (off_t) sizeof(func));
    const std::size_t BAD_SIZE = -2; // can't use -1 because that's the error value
    ASSERT_EQ(write(fd, &BAD_SIZE, sizeof(BAD_SIZE)), (ssize_t) sizeof(BAD_SIZE));

    // reset to start of swap
    ASSERT_EQ(lseek(fd, 0, SEEK_SET), (off_t) 0);

    // bad alloc
    EXPECT_EQ(QPTPool_generic_alloc_and_deserialize(fd, &func, nullptr), 1);
    EXPECT_EQ(func, nullptr);

    EXPECT_EQ(close(fd), 0);
    EXPECT_EQ(remove(temp), 0);
}

static int test_serialize_address(const int fd, QPTPool_f func, void *work, std::size_t *size) {
    if (write_size(fd, (void *) (uintptr_t) &func, sizeof(func)) != sizeof(func)) {
        return 1;
    }

    if (write_size(fd, &work, sizeof(work)) != sizeof(work)) {
        return 1;
    }

    *size += sizeof(func) + sizeof(work);

    return 0;
}

static int test_deserialize_address(const int fd, QPTPool_f *func, void **work) {
    if (read_size(fd, (void *) (uintptr_t) func, sizeof(*func)) != sizeof(*func)) {
        return 1;
    }

    if (read_size(fd, work, sizeof(*work)) != sizeof(*work)) {
        return 1;
    }

    return 0;
}
#endif

TEST(QueuePerThreadPool, enqueue_here) {
    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
    ASSERT_NE(ctx, nullptr);
    // not enqueued
    #ifdef QPTPOOL_SWAP
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_ERROR, return_data, nullptr,
                                   test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_ERROR);
    #else
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_ERROR, return_data, nullptr),
              QPTPool_enqueue_ERROR);
    #endif

    // 1 item
    #ifdef QPTPOOL_SWAP
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_WAIT,  return_data, nullptr,
                                   test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_WAIT);
    #else
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_WAIT,  return_data, nullptr),
              QPTPool_enqueue_WAIT);
    #endif

    #ifdef QPTPOOL_SWAP
    // need to set queue_limit first
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_SWAP,  return_data, nullptr,
                                   test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_ERROR);

    EXPECT_EQ(QPTPool_set_queue_limit(ctx, 1), 0);

    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_SWAP,  return_data, nullptr,
                                   test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_SWAP);
    #endif

    EXPECT_EQ(QPTPool_start(ctx), 0);
    QPTPool_stop(ctx);

    uint64_t expected = 1;
    #ifdef QPTPOOL_SWAP
    expected += THREADS + 1; // ran swapped cleanup once
    #endif

    EXPECT_EQ(QPTPool_threads_started(ctx),   expected);
    EXPECT_EQ(QPTPool_threads_completed(ctx), expected);

    QPTPool_destroy(ctx);
}

#ifdef QPTPOOL_SWAP
TEST(QueuePerThreadPool, enqueue_swappable) {
    QPTPool_ctx_t *ctx = QPTPool_init(1, nullptr);
    ASSERT_NE(ctx, nullptr);
    EXPECT_EQ(QPTPool_set_queue_limit(ctx, 1), 0);

    EXPECT_EQ(QPTPool_enqueue_swappable(ctx, return_data, nullptr,
                                        test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_WAIT);

    // args that is not freed
    EXPECT_EQ(QPTPool_enqueue_swappable(ctx, return_data, nullptr,
                                        test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_SWAP);

    // freed args
    EXPECT_EQ(QPTPool_enqueue_swappable(ctx, return_data, nullptr,
                                        test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_SWAP);

    EXPECT_EQ(QPTPool_start(ctx), 0);
    QPTPool_stop(ctx);

    EXPECT_EQ(QPTPool_threads_started(ctx),   (uint64_t) 2 + 3); // ran swapped cleanup twice
    EXPECT_EQ(QPTPool_threads_completed(ctx), (uint64_t) 2 + 3); // ran swapped cleanup twice

    QPTPool_destroy(ctx);
}
#endif

TEST(QueuePerThreadPool, wait_mem) {
    std::mutex mutex;

    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, &mutex);
    ASSERT_NE(ctx, nullptr);

    const uint64_t PUSH = 10;
    const uint64_t WAIT = 5;

    std::size_t counter = 0;
    for (uint64_t i = 0; i < PUSH; i++) {
        QPTPool_enqueue(ctx,
                        [](QPTPool_ctx_t *ctx, void *data) -> int {
                            std::mutex *mutex = static_cast<std::mutex *>(QPTPool_get_args_internal(ctx));
                            std::lock_guard<std::mutex> lock(*mutex);
                            increment_counter(ctx, data);
                            return 0;
                    }, &counter);
    }

    /* not running yet, so will return all work enqueued/remaining in the pool */
    EXPECT_EQ(QPTPool_wait_mem_lte(ctx, WAIT), PUSH);

    ASSERT_EQ(QPTPool_start(ctx), 0);

    /* wait for pool to have at most WAIT items left */
    EXPECT_LE(QPTPool_wait_mem_lte(ctx, WAIT), WAIT);

    /* wait for all work to complete */
    EXPECT_EQ(QPTPool_wait_mem(ctx), (uint64_t) 0);

    QPTPool_stop(ctx);
    QPTPool_destroy(ctx);

    EXPECT_EQ(QPTPool_wait_mem(nullptr), (uint64_t) 0);
}

TEST(QueuePerThreadPool, wait) {
    QPTPool_wait(nullptr);

    // not running, so nothing to wait for
    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_NE(ctx, nullptr);
        QPTPool_wait(ctx);
        QPTPool_destroy(ctx);
    }

    // wait on no work
    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_NE(ctx, nullptr);
        EXPECT_EQ(QPTPool_start(ctx), 0);
        QPTPool_wait(ctx);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }

    #ifdef QPTPOOL_SWAP
    // wait on enqueued work
    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_NE(ctx, nullptr);
        EXPECT_EQ(QPTPool_set_queue_limit(ctx, 1), 0);
        EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_SWAP, return_data, nullptr,
                                        test_serialize_address, test_deserialize_address),
                  QPTPool_enqueue_SWAP);
        EXPECT_EQ(QPTPool_start(ctx), 0);
        QPTPool_wait(ctx);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }
    #endif
}

TEST(QueuePerThreadPool, threads_started) {
    setup_pool(THREADS, nullptr);

    for (std::size_t i = 0; i < WORK_COUNT; i++) {
        QPTPool_enqueue(ctx, return_data, (void *) (uintptr_t) 1);
    }

    QPTPool_stop(ctx);

    EXPECT_EQ(QPTPool_threads_started(ctx),   WORK_COUNT);
    EXPECT_EQ(QPTPool_threads_completed(ctx), (uint64_t) 0);

    QPTPool_destroy(ctx);
}

TEST(QueuePerThreadPool, threads_completed) {
    setup_pool(THREADS, nullptr);


    for (std::size_t i = 0; i < WORK_COUNT; i++) {
        QPTPool_enqueue(ctx, return_data, nullptr);
    }

    QPTPool_stop(ctx);

    EXPECT_EQ(QPTPool_threads_started(ctx),   WORK_COUNT);
    EXPECT_EQ(QPTPool_threads_completed(ctx), WORK_COUNT);

    QPTPool_destroy(ctx);
}

TEST(QueuePerThreadPool, custom_next) {
    std::size_t *values = new std::size_t[WORK_COUNT]();

    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, values);
    ASSERT_NE(ctx, nullptr);
    ASSERT_EQ(QPTPool_set_next(ctx,
                               [](const std::size_t, const std::size_t prev, const std::size_t threads,
                                  void *, void *) -> std::size_t {
                                   return (prev?prev:threads) - 1;
                               }, nullptr), 0);
    ASSERT_EQ(QPTPool_start(ctx), 0);

    for (std::size_t i = 0; i < WORK_COUNT; i++) {
        struct test_work *work = (struct test_work *) calloc(1, sizeof(struct test_work));
        work->index = i;
        work->values = nullptr;

        QPTPool_enqueue(ctx,
                        [](QPTPool_ctx_t *ctx, void *data) -> int {
                            std::size_t *values = (std::size_t *) QPTPool_get_args_internal(ctx);
                            struct test_work *work = (struct test_work *) data;
                            values[work->index] = QPTPool_get_id(ctx);
                            free(work);
                            return 0;
                        },
                        work);
    }

    QPTPool_stop(ctx);

    EXPECT_EQ(QPTPool_threads_started(ctx), WORK_COUNT);

    // Every item must run on a valid worker; scheduling may choose the worker.
    for (std::size_t i = 0; i < WORK_COUNT; i++) {
        EXPECT_LT(values[i], THREADS);
    }

    QPTPool_destroy(ctx);
    delete [] values;
}

static void test_steal(const QPTPool_enqueue_dst queue, const bool find) {
    struct work_item {
        work_item()
            : tid(0),
              counter(0)
            {}

        std::size_t tid; // which thread is processing this work item
        std::atomic_uint64_t counter;
    };

    work_item w{};

    std::mutex mutex;

    QPTPool_ctx_t *ctx = QPTPool_init(2, &mutex);
    ASSERT_NE(ctx, nullptr);
    ASSERT_EQ(QPTPool_set_steal(ctx, 1, 1), 0);
    ASSERT_EQ(QPTPool_start(ctx), 0);

    // the first work item will be placed in src, but can be processed by any thread
    std::unique_lock<std::mutex> lock(mutex);
    EXPECT_EQ(QPTPool_enqueue(ctx,
                              [](QPTPool_ctx_t *ctx, void *data) -> int {
                                  work_item *w = static_cast<work_item *>(data);
                                  w->tid = QPTPool_get_id(ctx);
                                  increment_counter(ctx, &w->counter);

                                  // first work item is prevented from completing, blocking the thread
                                  std::mutex *mutex = static_cast<std::mutex *>(QPTPool_get_args_internal(ctx));
                                  std::unique_lock<std::mutex> lock(*mutex);
                                  return 0;
                              }, &w), QPTPool_enqueue_WAIT);

    // need to make sure only 1 work item got popped off
    // no racing here because only 1 thread runs
    // Wait for the worker to claim the first item.
    while (w.counter < 1) {
        std::this_thread::yield();
    }
    ASSERT_EQ(w.counter, 1U);

    uint64_t expected = 1;

    // no racing here because even though work is placed into
    // different threads, they end up getting stolen and run
    // serially by the thread that is not blocked
    if (find) {
        // place a work item behind the first work item for stealing
        #ifdef QPTPOOL_SWAP
        EXPECT_EQ(QPTPool_enqueue_here(ctx, w.tid, queue, increment_counter, &w.counter,
                                       nullptr, nullptr),
                  queue);
        #else
        EXPECT_EQ(QPTPool_enqueue_here(ctx, w.tid, queue, increment_counter, &w.counter),
                  queue);
        #endif

        // place a work item on the other thread, which triggers stealing the previous work item
        #ifdef QPTPOOL_SWAP
        EXPECT_EQ(QPTPool_enqueue_here(ctx, !w.tid, QPTPool_enqueue_WAIT, increment_counter, &w.counter,
                                       nullptr, nullptr),
                  QPTPool_enqueue_WAIT);
        #else
        EXPECT_EQ(QPTPool_enqueue_here(ctx, !w.tid, QPTPool_enqueue_WAIT, increment_counter, &w.counter),
                  QPTPool_enqueue_WAIT);
        #endif

        expected += 2;
    }
    else {
        // thread that is not blocked will look in both queues and not find anything to steal
    }

    // wait for thread that is not blocked to run its work (and stolen work item)
    // Wait for the available worker to process its expected work.
    while (w.counter < expected) {
        std::this_thread::yield();
    }
    ASSERT_EQ(w.counter, expected);

    // unlock thread src so that it can complete
    lock.unlock();

    QPTPool_stop(ctx);

    EXPECT_EQ(w.counter, expected);
    EXPECT_EQ(QPTPool_threads_started(ctx),   expected);
    EXPECT_EQ(QPTPool_threads_completed(ctx), expected);

    QPTPool_destroy(ctx);
}

TEST(QueuePerThreadPool, steal_nothing) {
    test_steal(QPTPool_enqueue_WAIT, false);
}

TEST(QueuePerThreadPool, steal_waiting) {
    test_steal(QPTPool_enqueue_WAIT, true);
}

TEST(QueuePerThreadPool, steal_claimed) {
    struct work_item {
        work_item(std::atomic_uint64_t &counter)
            :  tid(0),
               counter(counter)
            {}

        std::mutex mutex;
        std::size_t tid;
        std::atomic_uint64_t &counter;
    };

    std::atomic_uint64_t counter = 0;
    work_item wi[] = {counter, counter};
    // Keep both worker mutexes locked until the stealing checks release them.
    std::unique_lock<std::mutex> held[] = {
        std::unique_lock<std::mutex>(wi[0].mutex),
        std::unique_lock<std::mutex>(wi[1].mutex),
    };

    QPTPool_ctx_t *ctx = QPTPool_init(2, nullptr);
    ASSERT_NE(ctx, nullptr);
    ASSERT_EQ(QPTPool_set_steal(ctx, 1, 2), 0);

    QPTPool_f func = [](QPTPool_ctx_t *ctx, void *data) -> int {
        work_item *w = static_cast<work_item *>(data);
        w->tid = QPTPool_get_id(ctx);
        increment_counter(ctx, &w->counter);

        std::unique_lock<std::mutex> lock(w->mutex);
        return 0;
    };

    for (std::size_t i = 0; i < 2; i++) {
        work_item &w = wi[i];

        // each work item should be run by the target thread because
        // both threads start having work and both will block, so
        // nothing should be stolen
        #ifdef QPTPOOL_SWAP
        EXPECT_EQ(QPTPool_enqueue_here(ctx, i, QPTPool_enqueue_WAIT, func, &w,
                                       nullptr, nullptr),
                  QPTPool_enqueue_WAIT);
        #else
        EXPECT_EQ(QPTPool_enqueue_here(ctx, i, QPTPool_enqueue_WAIT, func, &w),
                  QPTPool_enqueue_WAIT);
        #endif
    }

    // trap this work item after the first work item
    #ifdef QPTPOOL_SWAP
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_WAIT, increment_counter, &counter,
                                   nullptr, nullptr),
              QPTPool_enqueue_WAIT);
    #else
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_WAIT, increment_counter, &counter),
              QPTPool_enqueue_WAIT);
    #endif

    ASSERT_EQ(QPTPool_start(ctx), 0);

    // need to make sure the first work item in each thread started
    // Wait until both initially targeted workers have started.
    while (counter < 2) {
        std::this_thread::yield();
    }
    ASSERT_EQ(counter, 2U);

    for (std::size_t i = 0; i < 2; i++) {
        EXPECT_EQ(wi[i].tid, i);
    }

    // let the work item in thread 1 complete so that thread 1
    // steals the first item from thread 0's claimed queue
    held[1].unlock();

    // wait for the stolen work item to finish
    // Wait until the unlocked worker has processed the stolen item.
    while (counter < 3) {
        std::this_thread::yield();
    }
    ASSERT_EQ(counter, 3U);

    // let thread 0 finish
    held[0].unlock();

    QPTPool_stop(ctx);

    const uint64_t expected = 3;
    EXPECT_EQ(counter, expected);
    EXPECT_EQ(QPTPool_threads_started(ctx),   expected);
    EXPECT_EQ(QPTPool_threads_completed(ctx), expected);

    QPTPool_destroy(ctx);
}

#ifdef QPTPOOL_SWAP
const char SWAPPED[] = "swapped";

/*
 * this function has to exist after the work item has
 * been swapped so it cannot be a temporary lambda
 */
static int swapped_function(QPTPool_ctx *, void *data) {
    char *buf = (char *) data;
    memcpy(buf, SWAPPED, sizeof(SWAPPED));
    return 0;
}

TEST(QueuePerThreadPool, swap) {
    char buf[1024] = {};
    char *ptr = buf;
    EXPECT_STRNE(buf, SWAPPED);

    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
    ASSERT_NE(ctx, nullptr);

    // swap has been zero-ed, but not started
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_SWAP, swapped_function, ptr,
                                   test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_ERROR);

    EXPECT_EQ(QPTPool_set_queue_limit(ctx, 1), 0);

    // swap has been started
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_SWAP, swapped_function, ptr,
                                   test_serialize_address, test_deserialize_address),
              QPTPool_enqueue_SWAP);

    ASSERT_EQ(QPTPool_start(ctx), 0);

    QPTPool_stop(ctx);

    EXPECT_STREQ(buf, SWAPPED);
    EXPECT_EQ(QPTPool_threads_started(ctx),    (uint64_t)    THREADS + 1); // ran swapped cleanup once
    EXPECT_EQ(QPTPool_threads_completed(ctx),  (uint64_t)    THREADS + 1); // ran swapped cleanup once
    EXPECT_EQ(QPTPool_work_swapped_count(ctx), (uint64_t)    1);
    EXPECT_GT(QPTPool_work_swapped_size(ctx),  (uint64_t)    0);

    QPTPool_destroy(ctx);
}
#endif

static void push_after_error(QPTPool_ctx_t *ctx) {
    EXPECT_EQ(QPTPool_enqueue(ctx, return_data, nullptr), QPTPool_enqueue_ERROR);

    #ifdef QPTPOOL_SWAP
    EXPECT_EQ(QPTPool_enqueue_swappable(ctx,
                                        return_data, nullptr,
                                        nullptr, nullptr),
              QPTPool_enqueue_ERROR);

    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_WAIT,
                                   return_data, nullptr,
                                   nullptr, nullptr),
              QPTPool_enqueue_ERROR);
    #else
    EXPECT_EQ(QPTPool_enqueue_here(ctx, 0, QPTPool_enqueue_WAIT,
                                   return_data, nullptr),
              QPTPool_enqueue_ERROR);
    #endif
}

TEST(QueuePerThreadPool, stop_on_error) {
    // enqueue before starting thread pool
    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        ASSERT_NE(ctx, nullptr);
        EXPECT_EQ(QPTPool_set_stop_on_error(ctx), 0);

        // push work that returns success
        EXPECT_EQ(QPTPool_enqueue(ctx, return_data, (void *) (uintptr_t) 0), QPTPool_enqueue_WAIT);

        // push work function that returns an error
        EXPECT_EQ(QPTPool_enqueue(ctx, return_data, (void *) (uintptr_t) 1), QPTPool_enqueue_WAIT);

        // start after enqueuing work
        ASSERT_EQ(QPTPool_start(ctx), 0);

        // wait for work to drain
        QPTPool_wait(ctx);

        // pushing again fails
        push_after_error(ctx);

        QPTPool_stop(ctx);

        EXPECT_GE(QPTPool_threads_started(ctx),   (uint64_t) 1); // at least 1 thread was started, possibly 2
        EXPECT_LE(QPTPool_threads_completed(ctx), (uint64_t) 1); // at most 1 thread completed successfully
        EXPECT_EQ(QPTPool_stopped_on_error(ctx),             1);

        QPTPool_destroy(ctx);
    }

    // enqueue after starting thread pool
    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        ASSERT_NE(ctx, nullptr);
        EXPECT_EQ(QPTPool_set_stop_on_error(ctx), 0);
        ASSERT_EQ(QPTPool_start(ctx), 0);

        // push work that returns success
        EXPECT_EQ(QPTPool_enqueue(ctx, return_data, (void *) (uintptr_t) 0), QPTPool_enqueue_WAIT);

        // wait for successful work to complete
        QPTPool_wait(ctx);

        // push work function that returns an error
        EXPECT_EQ(QPTPool_enqueue(ctx, return_data, (void *) (uintptr_t) 1), QPTPool_enqueue_WAIT);

        // wait for failed work to complete
        QPTPool_wait(ctx);

        // pushing again fails
        push_after_error(ctx);

        QPTPool_stop(ctx);

        EXPECT_EQ(QPTPool_threads_started(ctx),   (uint64_t) 2); // two threads must have started
        EXPECT_EQ(QPTPool_threads_completed(ctx), (uint64_t) 1); // only one thread completed successfully
        EXPECT_EQ(QPTPool_stopped_on_error(ctx),             1);

        QPTPool_destroy(ctx);
    }
}

TEST(QueuePerThreadPool, prop_nthreads) {
    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
    ASSERT_NE(ctx, nullptr);

    std::size_t nthreads = 0;
    EXPECT_EQ(QPTPool_get_nthreads(ctx, &nthreads), 0);
    EXPECT_EQ(nthreads, THREADS);

    EXPECT_EQ(QPTPool_get_nthreads(nullptr, &nthreads), 1);
    EXPECT_EQ(QPTPool_get_nthreads(ctx, nullptr), 0);

    QPTPool_destroy(ctx);
}

static void check_get_args(void *ptr) {
    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, ptr);
    ASSERT_NE(ctx, nullptr);

    void *args = nullptr;
    EXPECT_EQ(QPTPool_get_args(ctx, &args), 0);
    EXPECT_EQ(args, ptr);

    QPTPool_destroy(ctx);
}

TEST(QueuePerThreadPool, prop_args) {
    check_get_args(nullptr);
    check_get_args((void *) check_get_args);

    EXPECT_EQ(QPTPool_get_args(nullptr, nullptr), 1);
    EXPECT_EQ(QPTPool_get_args((QPTPool_ctx_t *) check_get_args, nullptr), 0);
}

static std::size_t test_next_func(const std::size_t, const std::size_t,
                                  const std::size_t, void *, void *) {
    return 0;
}

TEST(QueuePerThreadPool, prop_next) {
    // bad state
    {
        setup_pool(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_next(ctx, test_next_func, nullptr), 1);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }

    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_next(nullptr, test_next_func, nullptr), 1);
        EXPECT_EQ(QPTPool_set_next(ctx,     nullptr,        nullptr), 1);
        EXPECT_EQ(QPTPool_set_next(ctx,     test_next_func, nullptr), 0);

        QPTPoolNextFunc_t get_next_func = nullptr;
        void *get_next_func_args = nullptr;
        EXPECT_EQ(QPTPool_get_next(nullptr, &get_next_func, &get_next_func_args), 1);
        EXPECT_EQ(QPTPool_get_next(ctx,     nullptr,        &get_next_func_args), 0);
        EXPECT_EQ(QPTPool_get_next(ctx,     &get_next_func, nullptr),             0);
        EXPECT_EQ(QPTPool_get_next(ctx,     &get_next_func, &get_next_func_args), 0);
        EXPECT_EQ(get_next_func, test_next_func);
        EXPECT_EQ(get_next_func_args, nullptr);
        QPTPool_destroy(ctx);
    }

    // QPTPool_init_with_props with a non-NULL next_func should use it
    // instead of the default QPTPool_round_robin.
    {
        QPTPool_ctx_t *ctx = QPTPool_init_with_props(THREADS, nullptr,
                                                     test_next_func, nullptr,
                                                     0, "", 0, 0, 0);
        ASSERT_NE(ctx, nullptr);

        QPTPoolNextFunc_t get_next_func = nullptr;
        void *get_next_func_args = nullptr;
        EXPECT_EQ(QPTPool_get_next(ctx, &get_next_func, &get_next_func_args), 0);
        EXPECT_EQ(get_next_func, test_next_func);
        EXPECT_EQ(get_next_func_args, nullptr);

        QPTPool_destroy(ctx);
    }
}

#ifdef QPTPOOL_SWAP
TEST(QueuePerThreadPool, prop_queue_limit) {
    const uint64_t queue_limit = THREADS;

    char dir[1024];
    snprintf(dir, sizeof(dir), "%jd.swap.%" PRIu64,
             (intmax_t) getpid(), queue_limit / 2);

    // bad state
    {
        setup_pool(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_queue_limit(ctx,     queue_limit),      1);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }

    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_queue_limit(nullptr, queue_limit),      1);
        EXPECT_EQ(QPTPool_set_queue_limit(ctx,     queue_limit),      0);

        uint64_t get_queue_limit = 0;
        EXPECT_EQ(QPTPool_get_queue_limit(nullptr, &get_queue_limit), 1);
        EXPECT_EQ(QPTPool_get_queue_limit(ctx,     nullptr),          0);
        EXPECT_EQ(QPTPool_get_queue_limit(ctx,     &get_queue_limit), 0);
        EXPECT_EQ(get_queue_limit, static_cast<std::size_t>(THREADS));

        // swap path exists and is a directory
        EXPECT_EQ(mkdir(dir, S_IRWXU), 0);
        EXPECT_EQ(QPTPool_set_queue_limit(ctx,     queue_limit),      1);
        EXPECT_EQ(rmdir(dir), 0);

        // reset to 0 to destroy swap and not recreate it
        EXPECT_EQ(QPTPool_set_queue_limit(ctx,     0),                0);

        QPTPool_destroy(ctx);
    }

    // QPTPool_init_with_props instead of QPTPool_init
    {
        // swap path exists and is a directory
        EXPECT_EQ(mkdir(dir, S_IRWXU), 0);
        EXPECT_EQ(qptpool_init_with_props(THREADS, queue_limit), nullptr);
        EXPECT_EQ(rmdir(dir), 0);

        // good
        QPTPool_ctx_t *ctx = QPTPool_init_with_props(THREADS, nullptr, nullptr, nullptr, 1, "", 0, 0, 0);
        EXPECT_NE(ctx, nullptr);
        QPTPool_destroy(ctx);
    }
}

TEST(QueuePerThreadPool, prop_swap_prefix) {
    const char swap_prefix[] = "swap_prefix";

    // bad state
    {
        setup_pool(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_swap_prefix(ctx,    swap_prefix),       1);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }

    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_swap_prefix(nullptr, swap_prefix),      1);

        // set, but since queue_limit is 0, nothing happens
        EXPECT_EQ(QPTPool_set_swap_prefix(ctx,    swap_prefix),       0);

        const char *get_swap_prefix = nullptr;
        EXPECT_EQ(QPTPool_get_swap_prefix(nullptr, &get_swap_prefix), 1);
        EXPECT_EQ(QPTPool_get_swap_prefix(ctx,     nullptr),          0);
        EXPECT_EQ(QPTPool_get_swap_prefix(ctx,     &get_swap_prefix), 0);
        EXPECT_STREQ(get_swap_prefix, swap_prefix);

        // queue_limit > 0, so swap is started
        EXPECT_EQ(QPTPool_set_queue_limit(ctx,     THREADS),          0);
        EXPECT_EQ(QPTPool_set_swap_prefix(ctx,     swap_prefix),      0);

        // change swap prefix but swap path exists and is a directory
        char dir[1024];
        snprintf(dir, sizeof(dir), "%jd.swap.%zu",
                 (intmax_t) getpid(), THREADS / 2);
        EXPECT_EQ(mkdir(dir, S_IRWXU), 0);
        EXPECT_EQ(QPTPool_set_swap_prefix(ctx, ""), 1);
        EXPECT_EQ(rmdir(dir), 0);

        QPTPool_destroy(ctx);
    }
}
#endif

TEST(QueuePerThreadPool, prop_steal) {
    const uint64_t num = 1;
    const uint64_t denom = 2;

    // bad state
    {
        setup_pool(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_steal(ctx,    num, denom), 1);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }

    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_steal(nullptr, num, denom),             1);
        EXPECT_EQ(QPTPool_set_steal(ctx,     num, denom),             0);

        uint64_t get_num = 0;
        uint64_t get_denom = 0;
        EXPECT_EQ(QPTPool_get_steal(nullptr, &get_num, &get_denom),   1);
        EXPECT_EQ(QPTPool_get_steal(ctx,     nullptr,  &get_denom),   0);
        EXPECT_EQ(QPTPool_get_steal(ctx,     &get_num, nullptr),      0);
        EXPECT_EQ(QPTPool_get_steal(ctx,     &get_num, &get_denom),   0);
        EXPECT_EQ(get_num, num);
        EXPECT_EQ(get_denom, denom);
        QPTPool_destroy(ctx);
    }
}

TEST(QueuePerThreadPool, prop_stop_on_error) {
    // bad state
    {
        setup_pool(THREADS, nullptr);
        EXPECT_EQ(QPTPool_set_stop_on_error(ctx), 1);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }

    {
        QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
        EXPECT_EQ(QPTPool_stopped_on_error(ctx),                      0);
        EXPECT_EQ(QPTPool_set_stop_on_error(nullptr),                 1);
        EXPECT_EQ(QPTPool_set_stop_on_error(ctx),                     0);

        int stop_on_error = 0;
        EXPECT_EQ(QPTPool_get_stop_on_error(nullptr, &stop_on_error), 1);
        EXPECT_EQ(QPTPool_get_stop_on_error(ctx,     nullptr),        0);
        EXPECT_EQ(QPTPool_get_stop_on_error(ctx,     &stop_on_error), 0);
        EXPECT_EQ(stop_on_error,                                      1);
        EXPECT_EQ(QPTPool_stopped_on_error(nullptr),                  0);
        EXPECT_EQ(QPTPool_stopped_on_error(ctx),                      0);
        QPTPool_destroy(ctx);
    }
}

TEST(QueuePerThreadPool, errored) {
    EXPECT_EQ(QPTPool_errored(nullptr), 0);

    // no stop_on_error
    {
        QPTPool_ctx_t *ctx = QPTPool_init(1, nullptr);
        ASSERT_NE(ctx, nullptr);
        EXPECT_EQ(QPTPool_errored(ctx), 0);
        QPTPool_destroy(ctx);
    }

    // stop_on_error set, no error
    {
        QPTPool_ctx_t *ctx = QPTPool_init(1, nullptr);
        ASSERT_NE(ctx, nullptr);
        ASSERT_EQ(QPTPool_set_stop_on_error(ctx), 0);
        EXPECT_EQ(QPTPool_errored(ctx), 0);
        QPTPool_destroy(ctx);
    }

    // stop_on_error set, error occurred
    {
        QPTPool_ctx_t *ctx = QPTPool_init(1, nullptr);
        ASSERT_NE(ctx, nullptr);
        ASSERT_EQ(QPTPool_set_stop_on_error(ctx), 0);
        ASSERT_EQ(QPTPool_start(ctx), 0);
        EXPECT_EQ(QPTPool_enqueue(ctx, [](QPTPool_ctx_t *, void *) -> int { return 1; }, nullptr), QPTPool_enqueue_WAIT);
        QPTPool_wait(ctx);
        EXPECT_EQ(QPTPool_errored(ctx), 1);
        QPTPool_stop(ctx);
        QPTPool_destroy(ctx);
    }
}

TEST(QueuePerThreadPool, start_null_ctx) {
    // QPTPool_start with a null context should return an error.
    EXPECT_EQ(QPTPool_start(nullptr), 1);
}

TEST(QueuePerThreadPool, wait_mem_lte_null_ctx) {
    // QPTPool_wait_mem_lte with a null context should return 0.
    EXPECT_EQ(QPTPool_wait_mem_lte(nullptr, 0), (uint64_t) 0);
    EXPECT_EQ(QPTPool_wait_mem(nullptr), (uint64_t) 0);
}

TEST(QueuePerThreadPool, wait_mem_lte_before_start) {
    // Called before QPTPool_start, incomplete > 0, so the while loop
    // body does not execute and the function returns the incomplete count.
    QPTPool_ctx_t *ctx = QPTPool_init(THREADS, nullptr);
    ASSERT_NE(ctx, nullptr);

    // Enqueue work so incomplete > 0, but don't start the pool.
    EXPECT_EQ(QPTPool_enqueue(ctx, [](QPTPool_ctx_t *, void *) -> int { return 0; }, nullptr), QPTPool_enqueue_WAIT);

    // incomplete should be 1 since nothing has been processed yet.
    EXPECT_EQ(QPTPool_wait_mem_lte(ctx, 0), (uint64_t) 1);

    QPTPool_destroy(ctx);
}

TEST(QueuePerThreadPool, wait_mem_lte_stop_on_error) {
    // With stop_on_error set and errored == 1, the while loop condition
    // is false, so the function returns immediately without waiting.
    QPTPool_ctx_t *ctx = QPTPool_init(1, nullptr);
    ASSERT_NE(ctx, nullptr);
    ASSERT_EQ(QPTPool_set_stop_on_error(ctx), 0);
    ASSERT_EQ(QPTPool_start(ctx), 0);

    // Enqueue work that returns an error to set pool->errored = 1.
    EXPECT_EQ(QPTPool_enqueue(ctx, [](QPTPool_ctx_t *, void *) -> int { return 1; }, nullptr), QPTPool_enqueue_WAIT);
    QPTPool_wait(ctx);
    EXPECT_EQ(QPTPool_errored(ctx), 1);

    // wait_mem_lte should return immediately since errored == 1.
    EXPECT_EQ(QPTPool_wait_mem_lte(ctx, 0), (uint64_t) 0);

    QPTPool_stop(ctx);
    QPTPool_destroy(ctx);
}
