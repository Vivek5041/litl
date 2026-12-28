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
 */
#ifndef __HEM_H__
#define __HEM_H__

#include "padding.h"
#define LOCK_ALGORITHM "HEM"
#define NEED_CONTEXT 1
#define SUPPORT_WAITING 1


// typedef struct hem_node {
//     struct hem_node *volatile Grant;    // Points to Lock when granted
//     struct hem_node *volatile next;     // Next node in queue
//     char __pad[pad_to_cache_line(sizeof(struct hem_node *))];
//     // volatile uintptr_t spin __attribute__((aligned(L_CACHE_LINE_SIZE)));    // Spin flag for waiting
//     // volatile int socket __attribute__((aligned(L_CACHE_LINE_SIZE)));        // NUMA socket ID
// } hem_node_t __attribute__((aligned(L_CACHE_LINE_SIZE)));

typedef struct hem_mutex {
#if COND_VAR
    pthread_mutex_t posix_lock;
    char __pad[pad_to_cache_line(sizeof(pthread_mutex_t))];
#endif
    struct hem_mutex *volatile tail __attribute__((aligned(L_CACHE_LINE_SIZE))); // Tail of the implicit queue
} hem_mutex_t __attribute__((aligned(L_CACHE_LINE_SIZE)));

typedef void *hem_node_t;
typedef pthread_cond_t hem_cond_t;
hem_mutex_t *hem_mutex_create(const pthread_mutexattr_t *attr);
int hem_mutex_lock(hem_mutex_t *impl, hem_node_t *me);
int hem_mutex_trylock(hem_mutex_t *impl, hem_node_t *me);
void hem_mutex_unlock(hem_mutex_t *impl, hem_node_t *me);
int hem_mutex_destroy(hem_mutex_t *lock);
int hem_cond_init(hem_cond_t *cond, const pthread_condattr_t *attr);
int hem_cond_timedwait(hem_cond_t *cond, hem_mutex_t *lock, hem_node_t *me,
                       const struct timespec *ts);
int hem_cond_wait(hem_cond_t *cond, hem_mutex_t *lock, hem_node_t *me);
int hem_cond_signal(hem_cond_t *cond);
int hem_cond_broadcast(hem_cond_t *cond);
int hem_cond_destroy(hem_cond_t *cond);
void hem_thread_start(void);
void hem_thread_exit(void);
void hem_application_init(void);
void hem_application_exit(void);
void hem_init_context(hem_mutex_t *impl, hem_node_t *context, int number);

typedef hem_mutex_t lock_mutex_t;
typedef hem_node_t lock_context_t;
typedef hem_cond_t lock_cond_t;

#define lock_mutex_create hem_mutex_create
#define lock_mutex_lock hem_mutex_lock
#define lock_mutex_trylock hem_mutex_trylock
#define lock_mutex_unlock hem_mutex_unlock
#define lock_mutex_destroy hem_mutex_destroy
#define lock_cond_init hem_cond_init
#define lock_cond_timedwait hem_cond_timedwait
#define lock_cond_wait hem_cond_wait
#define lock_cond_signal hem_cond_signal
#define lock_cond_broadcast hem_cond_broadcast
#define lock_cond_destroy hem_cond_destroy
#define lock_thread_start hem_thread_start
#define lock_thread_exit hem_thread_exit
#define lock_application_init hem_application_init
#define lock_application_exit hem_application_exit
#define lock_init_context hem_init_context

#endif // __HEM_H__
