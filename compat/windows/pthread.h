/* The part of pthreads that libmosquitto uses, on the Windows API: upstream needs the pthreads4w library here.
 * With it publish, subscribe, unsubscribe and disconnect are safe from any thread, as on Linux. */
#ifndef LIBMOSQUITTO_CPP_PTHREAD_H
#define LIBMOSQUITTO_CPP_PTHREAD_H

#include <windows.h>

typedef SRWLOCK pthread_mutex_t;
#define pthread_mutex_init(m, attr) InitializeSRWLock(m)
#define pthread_mutex_destroy(m) ((void)(m))
#define pthread_mutex_lock(m) AcquireSRWLockExclusive(m)
#define pthread_mutex_unlock(m) ReleaseSRWLockExclusive(m)

typedef DWORD pthread_t;
#define pthread_self() GetCurrentThreadId()
/* mosquitto_loop_start() fails: the wrapper does not use it (see mosq::Client::run). */
#define pthread_create(thread, attr, function, argument) (-1)
#define pthread_join(thread, result) ((void)0)

#endif
