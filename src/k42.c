#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <assert.h>
#include <unistd.h>
#include <stdatomic.h>
#include <stdint.h>
#include <k42.h>

#include "waiting_policy.h"
#include "interpose.h"
#include "utils.h"

extern __thread unsigned int cur_thread_id;

k42_mutex_t *k42_mutex_create(const pthread_mutexattr_t *attr) {
    k42_mutex_t *impl = (k42_mutex_t *)alloc_cache_align(sizeof(k42_mutex_t));
    impl->tail = NULL;
    impl->next = NULL;
    impl->locked = 0;
#if COND_VAR
    REAL(pthread_mutex_init)(&impl->posix_lock, attr);
    DEBUG("Mutex init lock=%p posix_lock=%p\n", impl, &impl->posix_lock);
#endif
    return impl;
}

static int __k42_mutex_lock(k42_mutex_t *impl) {
    k42_mutex_t me;
    k42_mutex_t *pred, *succ;
    
    // Initialize the local node properly
    me.next = NULL;
    me.locked = 0;  // Start unlocked
    me.tail = NULL; // Initialize tail field
    
    COMPILER_BARRIER();
    
    // Add ourselves to the tail of the queue
    pred = xchg_64((void *)&impl->tail, &me);
    
    if (pred) {
        // We have a predecessor, so we need to wait
        me.locked = 1;  // Mark ourselves as locked/waiting
        
        COMPILER_BARRIER();
        
        // Link our predecessor to us
        pred->next = &me;
        
        COMPILER_BARRIER();
        
        // Wait until predecessor releases us
        while (me.locked == 1) {
            CPU_PAUSE();
        }
    }
    
    // At this point, we have the lock
    succ = me.next;
    
    if (!succ) {
        // No successor yet, try to become the new tail
        impl->next = NULL;
        
        COMPILER_BARRIER();
        
        // Try to atomically update tail from &me back to impl
        if (__sync_val_compare_and_swap(&impl->tail, &me, impl) != &me) {
            // CAS failed, someone added themselves after us
            // Wait for them to link to us
            while (!me.next) {
                CPU_PAUSE();
            }
            impl->next = me.next;
        }
    } else {
        // We already have a successor
        impl->next = succ;
    }
    
    return 0;
}

int k42_mutex_lock(k42_mutex_t *impl, k42_node_t *UNUSED(me)) {
    int ret = __k42_mutex_lock(impl);
    assert(ret == 0);
#if COND_VAR
    if (ret == 0) {
        DEBUG_PTHREAD("[%d] Lock posix=%p\n", cur_thread_id, &impl->posix_lock);
        assert(REAL(pthread_mutex_lock)(&impl->posix_lock) == 0);
    }
#endif
    DEBUG("[%d] Lock acquired posix=%p\n", cur_thread_id, &impl->posix_lock);
    return ret;
}

int k42_mutex_trylock(k42_mutex_t *impl, k42_node_t *UNUSED(me)) {
    // Try to acquire the lock only if no one is waiting
    if (__sync_val_compare_and_swap(&impl->tail, NULL, impl) == NULL) {
        impl->next = NULL;
#if COND_VAR
        assert(REAL(pthread_mutex_lock)(&impl->posix_lock) == 0);
#endif
        return 0;
    }
    return EBUSY;
}

static void __k42_mutex_unlock(k42_mutex_t *impl) {
    DEBUG("[%d] Unlocking lock=%p tail=%p \n", cur_thread_id, impl, impl->tail);
    
    k42_mutex_t *succ = impl->next;
    
    COMPILER_BARRIER();
    
    if (!succ) {
        // No known successor, try to release the lock completely
        if (__sync_val_compare_and_swap(&impl->tail, impl, NULL) == impl) {
            // Successfully released, no one is waiting
            return;
        }
        
        // Someone is waiting, wait for them to link to us
        while (!impl->next) {
            CPU_PAUSE();
        }
        succ = impl->next;
    }
    
    // Wake up the successor
    succ->locked = 0;
}

void k42_mutex_unlock(k42_mutex_t *impl, k42_node_t *UNUSED(me)) {
#if COND_VAR
    DEBUG_PTHREAD("[%d] Unlock posix=%p\n", cur_thread_id, &impl->posix_lock);
    assert(REAL(pthread_mutex_unlock)(&impl->posix_lock) == 0);
#endif
    __k42_mutex_unlock(impl);
}

int k42_mutex_destroy(k42_mutex_t *lock) {
#if COND_VAR
    REAL(pthread_mutex_destroy)(&lock->posix_lock);
#endif
    free(lock);
    return 0;
}

// Condition variable functions remain the same...
int k42_cond_init(k42_cond_t *cond, const pthread_condattr_t *attr) {
#if COND_VAR
    return REAL(pthread_cond_init)(cond, attr);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int k42_cond_timedwait(k42_cond_t *cond, k42_mutex_t *lock, k42_node_t *me,
                       const struct timespec *ts) {
#if COND_VAR
    int res;

    __k42_mutex_unlock(lock);
    DEBUG("[%d] Sleep cond=%p lock=%p posix_lock=%p\n", cur_thread_id, cond,
          lock, &(lock->posix_lock));
    DEBUG_PTHREAD("[%d] Cond posix = %p lock = %p\n", cur_thread_id, cond,
                  &lock->posix_lock);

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

    k42_mutex_lock(lock, me);

    return res;
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int k42_cond_wait(k42_cond_t *cond, k42_mutex_t *lock, k42_node_t *me) {
    return k42_cond_timedwait(cond, lock, me, 0);
}

int k42_cond_signal(k42_cond_t *cond) {
#if COND_VAR
    return REAL(pthread_cond_signal)(cond);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int k42_cond_broadcast(k42_cond_t *cond) {
#if COND_VAR
    DEBUG("[%d] Broadcast cond=%p\n", cur_thread_id, cond);
    return REAL(pthread_cond_broadcast)(cond);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

int k42_cond_destroy(k42_cond_t *cond) {
#if COND_VAR
    return REAL(pthread_cond_destroy)(cond);
#else
    fprintf(stderr, "Error cond_var not supported.");
    assert(0);
#endif
}

void k42_thread_start(void) {
}

void k42_thread_exit(void) {
}

void k42_application_init(void) {
}

void k42_application_exit(void) {
}

void k42_init_context(lock_mutex_t *UNUSED(impl),
                      lock_context_t *UNUSED(context), int UNUSED(number)) {
}
