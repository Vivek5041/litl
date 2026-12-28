/*
 * The MIT License (MIT)
 *
 * Copyright (c) 2016 Hugo Guiroux <hugo.guiroux at gmail dot com>
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of his software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 *
 *
 * Michael L. Scott. 2013.
 * Shared-Memory Synchronization.
 * Morgan & Claypool Publishers.
 *
 * Lock design summary:
 * This is just a test and set on the same memory location.
 */
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <sys/mman.h>
#include <pthread.h>
#include <assert.h>
#include <tas.h>
#include <stdatomic.h>

#include "waiting_policy.h"
#include "interpose.h"
#include "utils.h"

extern __thread unsigned int cur_thread_id;
__thread int depth = 0;
//__thread int count = 0;
static atomic_int total_depth = 0;
static atomic_int total_lock_count = 0;
// Add these two lines with your other global variables
static atomic_int total_lock_ops = 0;
static atomic_int total_unlock_ops = 0;

tas_mutex_t *tas_mutex_create(const pthread_mutexattr_t *attr) {
    tas_mutex_t *impl =
        (tas_mutex_t *)alloc_cache_align(sizeof(tas_mutex_t));
    impl->spin_lock = UNLOCKED;
    //count++;
    atomic_fetch_add(&total_lock_count, 1);
#if COND_VAR
    REAL(pthread_mutex_init)(&impl->posix_lock, attr);
#endif

    return impl;
}

int tas_mutex_lock(tas_mutex_t *impl,
                        tas_context_t *UNUSED(me)) {
    while (__sync_val_compare_and_swap(&impl->spin_lock, UNLOCKED, LOCKED) ==
           LOCKED)
        CPU_PAUSE();
#if COND_VAR
    int ret = REAL(pthread_mutex_lock)(&impl->posix_lock);

    assert(ret == 0);
#endif
    // Add this line to count the successful lock operation
    atomic_fetch_add(&total_lock_ops, 1);
    ++depth;
    // Atomically update the shared total_depth
    int current_max = atomic_load(&total_depth);
    
    // Loop until we successfully set a new max or find that our depth isn't the new max.
    while (depth > current_max) {
        // atomic_compare_exchange_weak attempts to set total_depth to `depth`
        // only if its current value is still `current_max`.
        // If it succeeds, we're done.
        // If it fails, another thread changed total_depth, so the function updates
        // `current_max` to that new value, and we loop again.
        if (atomic_compare_exchange_weak(&total_depth, &current_max, depth)) {
            break; 
        }
    }

    return 0;
}

int tas_mutex_trylock(tas_mutex_t *impl,
                           tas_context_t *UNUSED(me)) {
    if (__sync_val_compare_and_swap(&impl->spin_lock, UNLOCKED, LOCKED) ==
        UNLOCKED) {
#if COND_VAR
        int ret = 0;
        while ((ret = REAL(pthread_mutex_trylock)(&impl->posix_lock)) == EBUSY)
            CPU_PAUSE();

        assert(ret == 0);
#endif
        // Add this line to count the successful trylock operation
        atomic_fetch_add(&total_lock_ops, 1);
        ++depth;
        return 0;
    }

    return EBUSY;
}

void __tas_mutex_unlock(tas_mutex_t *impl) {
    //printf("[%d]: %d\n",cur_thread_id, depth );
    --depth;
    // Add this line to count the unlock operation
    atomic_fetch_add(&total_unlock_ops, 1);
    //if(cur_thread_id == 0)
    {
	//printf("[%d]: %d\n",cur_thread_id, atomic_load(&total_lock_count));
    }
    int old = __sync_val_compare_and_swap(&impl->spin_lock, LOCKED, UNLOCKED);
    assert(old == 0);
}

void tas_mutex_unlock(tas_mutex_t *impl,
                           tas_context_t *UNUSED(me)) {
#if COND_VAR
    int ret = REAL(pthread_mutex_unlock)(&impl->posix_lock);
    assert(ret == 0);
#endif
    __tas_mutex_unlock(impl);
}

int tas_mutex_destroy(tas_mutex_t *lock) {
#if COND_VAR
    REAL(pthread_mutex_destroy)(&lock->posix_lock);
#endif
    free(lock);
    lock = NULL;
    //printf("[%d]: %d\n",cur_thread_id, atomic_load(&total_lock_count));
    //printf("Total lock objects created: %d\n", atomic_load(&total_lock_count));
    return 0;
}

int tas_cond_init(tas_cond_t *cond, const pthread_condattr_t *attr) {
#if COND_VAR
    return REAL(pthread_cond_init)(cond, attr);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int tas_cond_timedwait(tas_cond_t *cond, tas_mutex_t *lock,
                            tas_context_t *me, const struct timespec *ts) {
#if COND_VAR
    int res;

    __tas_mutex_unlock(lock);

    if (ts)
        res = REAL(pthread_cond_timedwait)(cond, &lock->posix_lock, ts);
    else
        res = REAL(pthread_cond_wait)(cond, &lock->posix_lock);

    if (res != 0 && res != ETIMEDOUT) {
        fprintf(stderr, "Error on cond_{timed,}wait %d\n", res);
        assert(0);
    }

    int ret = 0;
    if ((ret = REAL(pthread_mutex_unlock)(&lock->posix_lock)) != 0) {
        fprintf(stderr, "Error on mutex_unlock %d\n", ret == EPERM);
        assert(0);
    }

    tas_mutex_lock(lock, me);

    return res;
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int tas_cond_wait(tas_cond_t *cond, tas_mutex_t *lock,
                       tas_context_t *me) {
    return tas_cond_timedwait(cond, lock, me, 0);
}

int tas_cond_signal(tas_cond_t *cond) {
#if COND_VAR
    return REAL(pthread_cond_signal)(cond);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int tas_cond_broadcast(tas_cond_t *cond) {
#if COND_VAR
    return REAL(pthread_cond_broadcast)(cond);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int tas_cond_destroy(tas_cond_t *cond) {
#if COND_VAR
    return REAL(pthread_cond_destroy)(cond);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

void tas_thread_start(void) {
}

void tas_thread_exit(void) {
}

void tas_application_init(void) {
}

void tas_application_exit(void) {
    printf("Total lock objects created: %d\n", atomic_load(&total_lock_count));
    printf("Total lock depth: %d\n", atomic_load(&total_depth));
    // Add these lines to print the new counts
    printf("Total successful lock operations: %d\n", atomic_load(&total_lock_ops));
    printf("Total unlock operations: %d\n", atomic_load(&total_unlock_ops));

}

void tas_init_context(lock_mutex_t *UNUSED(impl),
                           lock_context_t *UNUSED(context),
                           int UNUSED(number)) {
}
