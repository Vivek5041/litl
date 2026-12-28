#ifndef __K42_H__
#define __K42_H__
#include "padding.h"
#define LOCK_ALGORITHM "k42"
#define NEED_CONTEXT 0
#define SUPPORT_WAITING 1

typedef struct k42_mutex {
#if COND_VAR
    pthread_mutex_t posix_lock;
    char __pad[pad_to_cache_line(sizeof(pthread_mutex_t))];
#endif
    struct k42_mutex *volatile next __attribute__((aligned(L_CACHE_LINE_SIZE)));
    struct k42_mutex *volatile tail __attribute__((aligned(L_CACHE_LINE_SIZE)));
    volatile int locked __attribute__((aligned(L_CACHE_LINE_SIZE)));
} k42_mutex_t __attribute__((aligned(L_CACHE_LINE_SIZE)));

typedef pthread_cond_t k42_cond_t;
typedef void *k42_node_t;

k42_mutex_t *k42_mutex_create(const pthread_mutexattr_t *attr);
int k42_mutex_lock(k42_mutex_t *impl, k42_node_t *me);
int k42_mutex_trylock(k42_mutex_t *impl, k42_node_t *me);
void k42_mutex_unlock(k42_mutex_t *impl, k42_node_t *me);
int k42_mutex_destroy(k42_mutex_t *lock);
int k42_cond_init(k42_cond_t *cond, const pthread_condattr_t *attr);
int k42_cond_timedwait(k42_cond_t *cond, k42_mutex_t *lock, k42_node_t *me,
                       const struct timespec *ts);
int k42_cond_wait(k42_cond_t *cond, k42_mutex_t *lock, k42_node_t *me);
int k42_cond_signal(k42_cond_t *cond);
int k42_cond_broadcast(k42_cond_t *cond);
int k42_cond_destroy(k42_cond_t *cond);
void k42_thread_start(void);
void k42_thread_exit(void);
void k42_application_init(void);
void k42_application_exit(void);
void k42_init_context(k42_mutex_t *impl, k42_node_t *context, int number);

typedef k42_mutex_t lock_mutex_t;
typedef k42_node_t lock_context_t;
typedef k42_cond_t lock_cond_t;

#define lock_mutex_create k42_mutex_create
#define lock_mutex_lock k42_mutex_lock
#define lock_mutex_trylock k42_mutex_trylock
#define lock_mutex_unlock k42_mutex_unlock
#define lock_mutex_destroy k42_mutex_destroy
#define lock_cond_init k42_cond_init
#define lock_cond_timedwait k42_cond_timedwait
#define lock_cond_wait k42_cond_wait
#define lock_cond_signal k42_cond_signal
#define lock_cond_broadcast k42_cond_broadcast
#define lock_cond_destroy k42_cond_destroy
#define lock_thread_start k42_thread_start
#define lock_thread_exit k42_thread_exit
#define lock_application_init k42_application_init
#define lock_application_exit k42_application_exit
#define lock_init_context k42_init_context

#endif // __K42_H__
