/* Exploration only: a small LD_PRELOAD counter for the system calls a server
 * makes. At exit it writes one "name count" line per kind of call to the file
 * named by COUNT_OUT. Scratch tool for the throughput exploration.
 *
 *   gcc -O2 -shared -fPIC -o countshim.so countshim.c
 *   COUNT_OUT=/path/to/counts.txt LD_PRELOAD=/path/to/countshim.so kv-server ...
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define CALLS(X)                                                                             \
    X(0, recvfrom) X(1, recv) X(2, sendto) X(3, send) X(4, setsockopt) X(5, epoll_wait)       \
    X(6, epoll_pwait) X(7, epoll_pwait2) X(8, read) X(9, write) X(10, writev) X(11, fdatasync) \
    X(12, fsync) X(13, futex) X(14, nanosleep) X(15, accept4) X(16, accept)

#define CALL_COUNT 17
static atomic_long counts[CALL_COUNT];

#define WRAP(index, name, type, params, args)                              \
    static type (*real_##name) params;                                     \
    type name params {                                                     \
        if (!real_##name) real_##name = dlsym(RTLD_NEXT, #name);           \
        atomic_fetch_add_explicit(&counts[index], 1, memory_order_relaxed); \
        return real_##name args;                                            \
    }

WRAP(0, recvfrom, ssize_t, (int fd, void *b, size_t n, int f, struct sockaddr *a, socklen_t *l),
     (fd, b, n, f, a, l))
WRAP(1, recv, ssize_t, (int fd, void *b, size_t n, int f), (fd, b, n, f))
WRAP(2, sendto, ssize_t, (int fd, const void *b, size_t n, int f, const struct sockaddr *a, socklen_t l),
     (fd, b, n, f, a, l))
WRAP(3, send, ssize_t, (int fd, const void *b, size_t n, int f), (fd, b, n, f))
WRAP(4, setsockopt, int, (int fd, int level, int name, const void *v, socklen_t l), (fd, level, name, v, l))
WRAP(5, epoll_wait, int, (int fd, struct epoll_event *e, int max, int timeout), (fd, e, max, timeout))
WRAP(6, epoll_pwait, int,
     (int fd, struct epoll_event *e, int max, int timeout, const sigset_t *mask),
     (fd, e, max, timeout, mask))
WRAP(7, epoll_pwait2, int,
     (int fd, struct epoll_event *e, int max, const struct timespec *timeout, const sigset_t *mask),
     (fd, e, max, timeout, mask))
WRAP(8, read, ssize_t, (int fd, void *b, size_t n), (fd, b, n))
WRAP(9, write, ssize_t, (int fd, const void *b, size_t n), (fd, b, n))
WRAP(10, writev, ssize_t, (int fd, const struct iovec *v, int c), (fd, v, c))
WRAP(11, fdatasync, int, (int fd), (fd))
WRAP(12, fsync, int, (int fd), (fd))
WRAP(13, futex, int, (int *uaddr, int op, int val, const struct timespec *timeout, int *uaddr2, int val3),
     (uaddr, op, val, timeout, uaddr2, val3))
WRAP(14, nanosleep, int, (const struct timespec *req, struct timespec *rem), (req, rem))
WRAP(15, accept4, int, (int fd, struct sockaddr *a, socklen_t *l, int flags), (fd, a, l, flags))
WRAP(16, accept, int, (int fd, struct sockaddr *a, socklen_t *l), (fd, a, l))

#define NAME(index, name) #name,
static const char *names[CALL_COUNT] = {CALLS(NAME)};

__attribute__((destructor)) static void report(void) {
    const char *path = getenv("COUNT_OUT");
    if (!path) return;
    FILE *out = fopen(path, "w");
    if (!out) return;
    for (int i = 0; i < CALL_COUNT; i++) {
        long count = atomic_load_explicit(&counts[i], memory_order_relaxed);
        if (count) fprintf(out, "%s %ld\n", names[i], count);
    }
    fclose(out);
}
