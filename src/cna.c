#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <sys/mman.h>
#include <pthread.h>
#include <assert.h>
#include <unistd.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <time.h>

// Define COND_VAR support
#ifndef COND_VAR
#define COND_VAR 1
#endif

// Include the corrected header
#include "cna.h"
#include "waiting_policy.h"
#include "interpose.h"
#include "utils.h"

/* Thread-local storage for thread ID */
extern __thread unsigned int cur_thread_id;
__thread intptr_t tid = 0;

/* CNA-specific globals */
_Atomic(bool) cna_threshold_reached = false;


/* NUMA node detection - simplified version */
static int get_numa_node(void) {
    // Simple heuristic: use thread ID modulo 2
    // In a real implementation, you'd use numa_node_of_cpu() or similar
    return (int)(tid % 2);
}

/* Helper function to get current NUMA node */
static int current_numa_node(void) {
    return get_numa_node();
}

/* Helper function to determine if lock should be kept local */
static bool keep_lock_local(void) {
    return atomic_load_explicit(&cna_threshold_reached, memory_order_relaxed);
}

/* Find successor using CNA cohort logic */
static cna_node_t *find_successor(cna_node_t *me) {
    cna_node_t *next = atomic_load_explicit(&me->next, memory_order_relaxed);
    if (!next) return NULL;
    
    int mySocket = atomic_load_explicit(&me->socket, memory_order_relaxed);
    
    if (mySocket == -1)
        mySocket = current_numa_node();
    
    if (atomic_load_explicit(&next->socket, memory_order_relaxed) == mySocket)
        return next;
    
    cna_node_t *secHead = next;
    cna_node_t *secTail = next;
    cna_node_t *cur = atomic_load_explicit(&next->next, memory_order_acquire);
    
    while (cur) {
        if (atomic_load_explicit(&cur->socket, memory_order_relaxed) == mySocket) {
            uintptr_t spin_val = atomic_load_explicit(&me->spin, memory_order_relaxed);
            if (spin_val > 1) {
                cna_node_t *spin = (cna_node_t *)spin_val;
                cna_node_t *_secTail = atomic_load_explicit(&spin->secTail, memory_order_relaxed);
                atomic_store_explicit(&_secTail->next, secHead, memory_order_relaxed);
            } else {
                atomic_store_explicit(&me->spin, (uintptr_t)secHead, memory_order_relaxed);
            }
            atomic_store_explicit(&secTail->next, NULL, memory_order_relaxed);
            cna_node_t *spin = (cna_node_t *)atomic_load_explicit(&me->spin, memory_order_relaxed);
            atomic_store_explicit(&spin->secTail, secTail, memory_order_relaxed);
            return cur;
        }
        secTail = cur;
        cur = atomic_load_explicit(&cur->next, memory_order_acquire);
    }
    return NULL;
}

cna_mutex_t *cna_mutex_create(const pthread_mutexattr_t *attr) {
    cna_mutex_t *impl = (cna_mutex_t *)alloc_cache_align(sizeof(cna_mutex_t));
    atomic_store_explicit(&impl->tail, NULL, memory_order_relaxed);
    
#if COND_VAR
    int ret = REAL(pthread_mutex_init)(&impl->posix_lock, attr);
    if (ret != 0) {
        fprintf(stderr, "pthread_mutex_init failed: %s\n", strerror(ret));
        free(impl);
        return NULL;
    }
    DEBUG("CNA Mutex init lock=%p posix_lock=%p\n", impl, &impl->posix_lock);
#endif
    return impl;
}

static int __cna_mutex_lock(cna_mutex_t *impl, cna_node_t *me) {
    assert(me != NULL);
    
    /* Initialize node atomically */
    atomic_store_explicit(&me->next, NULL, memory_order_relaxed);
    atomic_store_explicit(&me->socket, -1, memory_order_relaxed);
    atomic_store_explicit(&me->spin, 0, memory_order_relaxed);
    atomic_store_explicit(&me->secTail, NULL, memory_order_relaxed);
    
    /* Atomically enqueue at tail */
    cna_node_t *tail = atomic_exchange_explicit(&impl->tail, me, memory_order_seq_cst);
    
    if (!tail) {
        /* No one there, we got the lock */
        atomic_store_explicit(&me->spin, 1, memory_order_relaxed);
        DEBUG("[%d] (1) CNA Locking lock=%p tail=%p me=%p\n", cur_thread_id, impl, tail, me);
        return 0;
    }
    
    /* Someone there, need to wait */
    atomic_store_explicit(&me->socket, current_numa_node(), memory_order_relaxed);
    atomic_store_explicit(&tail->next, me, memory_order_release);
    
    /* Wait for lock */
    while (!atomic_load_explicit(&me->spin, memory_order_acquire)) {
        CPU_PAUSE();
    }
    
    DEBUG("[%d] (2) CNA Locking lock=%p tail=%p me=%p socket=%d\n", 
          cur_thread_id, impl, tail, me, atomic_load_explicit(&me->socket, memory_order_relaxed));
    return 0;
}

int cna_mutex_lock(cna_mutex_t *impl, cna_node_t *me) {
    int ret = __cna_mutex_lock(impl, me);
    assert(ret == 0);
#if COND_VAR
    if (ret == 0) {
        DEBUG_PTHREAD("[%d] Lock posix=%p\n", cur_thread_id, &impl->posix_lock);
        ret = REAL(pthread_mutex_lock)(&impl->posix_lock);
        if (ret != 0) {
            fprintf(stderr, "pthread_mutex_lock failed: %s\n", strerror(ret));
            return ret;
        }
    }
#endif
    DEBUG("[%d] CNA Lock acquired posix=%p\n", cur_thread_id, &impl->posix_lock);
    return ret;
}

int cna_mutex_trylock(cna_mutex_t *impl, cna_node_t *me) {
    assert(me != NULL);
    
    /* Initialize node */
    atomic_store_explicit(&me->next, NULL, memory_order_relaxed);
    atomic_store_explicit(&me->socket, -1, memory_order_relaxed);
    atomic_store_explicit(&me->spin, 1, memory_order_relaxed);
    atomic_store_explicit(&me->secTail, NULL, memory_order_relaxed);
    
    /* Try to get lock if no one is waiting */
    cna_node_t *expected = NULL;
    if (atomic_compare_exchange_strong_explicit(&impl->tail, &expected, me, 
                                              memory_order_seq_cst, memory_order_seq_cst)) {
        DEBUG("[%d] CNA TryLocking lock=%p tail=%p me=%p\n", cur_thread_id, impl, expected, me);
#if COND_VAR
        DEBUG_PTHREAD("[%d] Lock posix=%p\n", cur_thread_id, &impl->posix_lock);
        int ret = REAL(pthread_mutex_trylock)(&impl->posix_lock);
        if (ret == EBUSY) {
            /* Revert the atomic operation */
            atomic_store_explicit(&impl->tail, NULL, memory_order_relaxed);
            return EBUSY;
        }
        if (ret != 0) {
            fprintf(stderr, "pthread_mutex_trylock failed: %s\n", strerror(ret));
            atomic_store_explicit(&impl->tail, NULL, memory_order_relaxed);
            return ret;
        }
#endif
        return 0;
    }
    
    return EBUSY;
}

static void __cna_mutex_unlock(cna_mutex_t *impl, cna_node_t *me) {
    DEBUG("[%d] CNA Unlocking lock=%p me=%p socket=%d\n", 
          cur_thread_id, impl, me, atomic_load_explicit(&me->socket, memory_order_relaxed));
    
    /* Check if we have a successor */
    if (!atomic_load_explicit(&me->next, memory_order_acquire)) {
        uintptr_t spin_val = atomic_load_explicit(&me->spin, memory_order_relaxed);
        if (spin_val == 1) {
            /* No secondary queue, try to release completely */
            cna_node_t *local_me = me;
            if (atomic_compare_exchange_strong_explicit(&impl->tail, &local_me, NULL, 
                                                      memory_order_seq_cst, memory_order_seq_cst)) {
                return;
            }
        } else {
            /* We have a secondary queue, try to make it the new tail */
            cna_node_t *secHead = (cna_node_t *)spin_val;
            cna_node_t *local_me = me;
            cna_node_t *secTail = atomic_load_explicit(&secHead->secTail, memory_order_relaxed);
            if (atomic_compare_exchange_strong_explicit(&impl->tail, &local_me, secTail,
                                                      memory_order_seq_cst, memory_order_seq_cst)) {
                atomic_store_explicit(&secHead->spin, 1, memory_order_release);
                return;
            }
        }
        
        /* Wait for successor to appear */
        while (atomic_load_explicit(&me->next, memory_order_relaxed) == NULL) {
            CPU_PAUSE();
        }
    }
    
    /* Determine successor using CNA logic */
    cna_node_t *succ = NULL;
    uintptr_t spin_val = atomic_load_explicit(&me->spin, memory_order_relaxed);
    
    if (keep_lock_local() && (succ = find_successor(me))) {
        /* Hand off to local successor, preserving secondary queue */
        atomic_store_explicit(&succ->spin, spin_val, memory_order_release);
    } else if (spin_val > 1) {
        /* We have a secondary queue, hand off to it */
        succ = (cna_node_t *)spin_val;
        cna_node_t *secTail = atomic_load_explicit(&succ->secTail, memory_order_relaxed);
        cna_node_t *next = atomic_load_explicit(&me->next, memory_order_relaxed);
        atomic_store_explicit(&secTail->next, next, memory_order_relaxed);
        atomic_store_explicit(&succ->spin, 1, memory_order_release);
    } else {
        /* Simple handoff to next node */
        succ = atomic_load_explicit(&me->next, memory_order_relaxed);
        atomic_store_explicit(&succ->spin, 1, memory_order_release);
    }
}

void cna_mutex_unlock(cna_mutex_t *impl, cna_node_t *me) {
#if COND_VAR
    DEBUG_PTHREAD("[%d] Unlock posix=%p\n", cur_thread_id, &impl->posix_lock);
    int ret = REAL(pthread_mutex_unlock)(&impl->posix_lock);
    if (ret != 0) {
        fprintf(stderr, "pthread_mutex_unlock failed: %s\n", strerror(ret));
    }
#endif
    __cna_mutex_unlock(impl, me);
}

int cna_mutex_destroy(cna_mutex_t *lock) {
    if (!lock) return EINVAL;
    
#if COND_VAR
    int ret = REAL(pthread_mutex_destroy)(&lock->posix_lock);
    if (ret != 0) {
        fprintf(stderr, "pthread_mutex_destroy failed: %s\n", strerror(ret));
    }
#endif
    free(lock);
    return 0;
}

int cna_cond_init(cna_cond_t *cond, const pthread_condattr_t *attr) {
#if COND_VAR
    return REAL(pthread_cond_init)(cond, attr);
#else
    fprintf(stderr, "Error: cond_var not supported.\n");
    return ENOSYS;
#endif
}

int cna_cond_timedwait(cna_cond_t *cond, cna_mutex_t *lock, cna_node_t *me,
                       const struct timespec *ts) {
#if COND_VAR
    int res;
    __cna_mutex_unlock(lock, me);
    DEBUG("[%d] Sleep cond=%p lock=%p posix_lock=%p\n", cur_thread_id, cond,
          lock, &(lock->posix_lock));
    DEBUG_PTHREAD("[%d] Cond posix = %p lock = %p\n", cur_thread_id, cond,
                  &lock->posix_lock);
    
    if (ts)
        res = REAL(pthread_cond_timedwait)(cond, &lock->posix_lock, ts);
    else
        res = REAL(pthread_cond_wait)(cond, &lock->posix_lock);
    
    if (res != 0 && res != ETIMEDOUT) {
        fprintf(stderr, "Error on cond_{timed,}wait %d: %s\n", res, strerror(res));
    }
    
    int ret = REAL(pthread_mutex_unlock)(&lock->posix_lock);
    if (ret != 0) {
        fprintf(stderr, "Error on mutex_unlock %d: %s\n", ret, strerror(ret));
    }
    
    cna_mutex_lock(lock, me);
    return res;
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int cna_cond_wait(cna_cond_t *cond, cna_mutex_t *lock, cna_node_t *me) {
    return cna_cond_timedwait(cond, lock, me, NULL);
}

int cna_cond_signal(cna_cond_t *cond) {
#if COND_VAR
    return REAL(pthread_cond_signal)(cond);
#else
    fprintf(stderr, "Error: cond_var not supported.\n");
    return ENOSYS;
#endif
}

int cna_cond_broadcast(cna_cond_t *cond) {
#if COND_VAR
    DEBUG("[%d] Broadcast cond=%p\n", cur_thread_id, cond);
    return REAL(pthread_cond_broadcast)(cond);
#else
    fprintf(stderr, "Error: cond_var not supported.\n");
    return ENOSYS;
#endif
}

int cna_cond_destroy(cna_cond_t *cond) {
#if COND_VAR
    return REAL(pthread_cond_destroy)(cond);
#else
    fprintf(stderr, "Error: cond_var not supported.\n");
    return ENOSYS;
#endif
}

void cna_thread_start(void) {
    /* Initialize thread-local variables */
    tid = cur_thread_id;
}

void cna_thread_exit(void) {
    /* Cleanup thread-local resources if needed */
}

void cna_application_init(void) {
    /* Initialize CNA-specific globals */
    atomic_store_explicit(&cna_threshold_reached, false, memory_order_relaxed);
}

void cna_application_exit(void) {
    /* Cleanup application-wide resources if needed */
}

void cna_init_context(cna_mutex_t *impl, cna_node_t *context, int number) {
    /* Initialize context if needed */
}