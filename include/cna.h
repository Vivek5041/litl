#ifndef __CNA_H__
#define __CNA_H__

#include "padding.h"
#include <stdatomic.h>
#include <stdint.h>
#include <pthread.h>
#include <stdbool.h>

#define LOCK_ALGORITHM "CNA"
#define NEED_CONTEXT 1
#define SUPPORT_WAITING 1

typedef struct cna_node {
    _Atomic(uintptr_t) spin;
    char __pad1[pad_to_cache_line(sizeof(_Atomic(uintptr_t)))];
    _Atomic(int) socket;
    char __pad2[pad_to_cache_line(sizeof(_Atomic(int)))];
    _Atomic(struct cna_node *) secTail;
    char __pad3[pad_to_cache_line(sizeof(_Atomic(struct cna_node *)))];
    _Atomic(struct cna_node *) next;
    char __pad4[pad_to_cache_line(sizeof(_Atomic(struct cna_node *)))];
} cna_node_t __attribute__((aligned(L_CACHE_LINE_SIZE)));

typedef struct cna_mutex {
#if COND_VAR
    pthread_mutex_t posix_lock;
    char __pad1[pad_to_cache_line(sizeof(pthread_mutex_t))];
#endif
    _Atomic(cna_node_t *) tail __attribute__((aligned(L_CACHE_LINE_SIZE)));
    char __pad2[pad_to_cache_line(sizeof(_Atomic(cna_node_t *)))];
} cna_mutex_t __attribute__((aligned(L_CACHE_LINE_SIZE)));

typedef pthread_cond_t cna_cond_t;

/* CNA lock interface functions */
cna_mutex_t *cna_mutex_create(const pthread_mutexattr_t *attr);
int cna_mutex_lock(cna_mutex_t *impl, cna_node_t *me);
int cna_mutex_trylock(cna_mutex_t *impl, cna_node_t *me);
void cna_mutex_unlock(cna_mutex_t *impl, cna_node_t *me);
int cna_mutex_destroy(cna_mutex_t *lock);

/* Condition variable functions */
int cna_cond_init(cna_cond_t *cond, const pthread_condattr_t *attr);
int cna_cond_timedwait(cna_cond_t *cond, cna_mutex_t *lock, cna_node_t *me,
                       const struct timespec *ts);
int cna_cond_wait(cna_cond_t *cond, cna_mutex_t *lock, cna_node_t *me);
int cna_cond_signal(cna_cond_t *cond);
int cna_cond_broadcast(cna_cond_t *cond);
int cna_cond_destroy(cna_cond_t *cond);

/* Thread and application lifecycle functions */
void cna_thread_start(void);
void cna_thread_exit(void);
void cna_application_init(void);
void cna_application_exit(void);
void cna_init_context(cna_mutex_t *impl, cna_node_t *context, int number);

/* Generic lock interface mappings */
typedef cna_mutex_t lock_mutex_t;
typedef cna_node_t lock_context_t;
typedef cna_cond_t lock_cond_t;

#define lock_mutex_create cna_mutex_create
#define lock_mutex_lock cna_mutex_lock
#define lock_mutex_trylock cna_mutex_trylock
#define lock_mutex_unlock cna_mutex_unlock
#define lock_mutex_destroy cna_mutex_destroy
#define lock_cond_init cna_cond_init
#define lock_cond_timedwait cna_cond_timedwait
#define lock_cond_wait cna_cond_wait
#define lock_cond_signal cna_cond_signal
#define lock_cond_broadcast cna_cond_broadcast
#define lock_cond_destroy cna_cond_destroy
#define lock_thread_start cna_thread_start
#define lock_thread_exit cna_thread_exit
#define lock_application_init cna_application_init
#define lock_application_exit cna_application_exit
#define lock_init_context cna_init_context

#endif // __CNA_H__