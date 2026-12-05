/* Test shim for the sync-order scenario. The validator compiles it to a shared
 * library and starts a server with LD_PRELOAD pointing at it. It is never part
 * of a server build, and it changes only what its environment asks for.
 *
 *   SHIM_LOG             file that receives one line per intercepted call
 *   SHIM_SYNC_HOLD_MS    delay before every fsync and fdatasync, so that a
 *                        reply sent before its sync completes shows in the log
 *   SHIM_FAIL_FDATASYNC  the fdatasync call, counted from 1, that fails with EIO
 *
 * Line format:
 *   <seconds>.<nanoseconds> <CALL> fd=<n> ret=<n> errno=<n> len=<n> [data=<hex>] path=<target>
 *
 * CALL is WRITE, WRITEV, SEND, SENDMSG, FDATASYNC_BEGIN, FDATASYNC_END,
 * FSYNC_BEGIN, or FSYNC_END. `ret` is what the call returned: the byte count
 * for a write or a send, 0 or -1 for a sync. `path` is where /proc/self/fd
 * points at the time of the call, so each sync and each append is tied to its
 * own file. For an fdatasync call, FDATASYNC_BEGIN carries the call number in
 * `ret`.
 *
 * Writes to anon_inode descriptors are not logged. Async runtimes wake their
 * threads through them, and they say nothing about the log.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#define DATA_BYTES 24

static FILE *log_file;
static unsigned hold_ms;
static long fail_at = -1;
static atomic_long fdatasync_calls;
static __thread int in_hook;

static void hold(void) {
    struct timespec pause = {hold_ms / 1000, (hold_ms % 1000) * 1000000L};
    nanosleep(&pause, 0);
}

/* One line under the stream lock, so lines from different threads never interleave. */
static void emit(
    const char *call,
    int fd,
    long ret,
    int err,
    size_t len,
    const unsigned char *data,
    size_t data_len
) {
    if (!log_file) return;
    char target[PATH_MAX + 1];
    char link[64];
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, target, sizeof target - 1);
    if (n < 0) n = 0;
    target[n] = 0;
    if ((strcmp(call, "WRITE") == 0 || strcmp(call, "WRITEV") == 0)
        && strncmp(target, "anon_inode:", 11) == 0) {
        return;
    }
    in_hook = 1;
    flockfile(log_file);
    fprintf(
        log_file,
        "%ld.%09ld %s fd=%d ret=%ld errno=%d len=%zu",
        now.tv_sec,
        now.tv_nsec,
        call,
        fd,
        ret,
        err,
        len
    );
    if (data && data_len > 0) {
        fputs(" data=", log_file);
        for (size_t i = 0; i < data_len && i < DATA_BYTES; i++) {
            fprintf(log_file, "%02x", data[i]);
        }
    }
    fprintf(log_file, " path=%s\n", n ? target : "?");
    fflush(log_file);
    funlockfile(log_file);
    in_hook = 0;
}

static void emit_iov(
    const char *call,
    int fd,
    ssize_t result,
    int saved,
    const struct iovec *iov,
    size_t iovcnt
) {
    size_t total = 0;
    for (size_t i = 0; i < iovcnt; i++) {
        total += iov[i].iov_len;
    }
    unsigned char sample[DATA_BYTES];
    size_t copied = 0;
    if (result > 0) {
        size_t limit = (size_t)result < DATA_BYTES ? (size_t)result : DATA_BYTES;
        for (size_t i = 0; i < iovcnt && copied < limit; i++) {
            if (!iov[i].iov_base || iov[i].iov_len == 0) continue;
            size_t need = limit - copied;
            size_t take = iov[i].iov_len < need ? iov[i].iov_len : need;
            memcpy(sample + copied, iov[i].iov_base, take);
            copied += take;
        }
    }
    emit(call, fd, result, result < 0 ? saved : 0, total, copied ? sample : NULL, copied);
}

static int sync_call(int fdatasync, int fd) {
    static int (*real_fdatasync)(int);
    static int (*real_fsync)(int);
    long call = 0;
    if (fdatasync) {
        if (!real_fdatasync) real_fdatasync = dlsym(RTLD_NEXT, "fdatasync");
        call = atomic_fetch_add(&fdatasync_calls, 1) + 1;
    } else if (!real_fsync) {
        real_fsync = dlsym(RTLD_NEXT, "fsync");
    }
    emit(fdatasync ? "FDATASYNC_BEGIN" : "FSYNC_BEGIN", fd, call, 0, 0, NULL, 0);
    hold();
    if (fdatasync && call == fail_at) {
        errno = EIO;
        emit("FDATASYNC_END", fd, -1, EIO, 0, NULL, 0);
        return -1;
    }
    int result = fdatasync ? real_fdatasync(fd) : real_fsync(fd);
    int saved = errno;
    emit(fdatasync ? "FDATASYNC_END" : "FSYNC_END", fd, result, result ? saved : 0, 0, NULL, 0);
    if (result) errno = saved;
    return result;
}

int fdatasync(int fd) { return sync_call(1, fd); }
int fsync(int fd) { return sync_call(0, fd); }

ssize_t write(int fd, const void *buf, size_t count) {
    static ssize_t (*real)(int, const void *, size_t);
    if (!real) real = dlsym(RTLD_NEXT, "write");
    ssize_t result = real(fd, buf, count);
    if (!in_hook) {
        int saved = errno;
        size_t written = result > 0 ? (size_t)result : 0;
        emit("WRITE", fd, result, result < 0 ? saved : 0, count, written ? buf : NULL, written);
        errno = saved;
    }
    return result;
}

ssize_t writev(int fd, const struct iovec *iov, int iovcnt) {
    static ssize_t (*real)(int, const struct iovec *, int);
    if (!real) real = dlsym(RTLD_NEXT, "writev");
    ssize_t result = real(fd, iov, iovcnt);
    if (!in_hook) {
        int saved = errno;
        size_t count = (iov && iovcnt > 0) ? (size_t)iovcnt : 0;
        emit_iov("WRITEV", fd, result, saved, iov, count);
        errno = saved;
    }
    return result;
}

ssize_t send(int fd, const void *buf, size_t count, int flags) {
    static ssize_t (*real)(int, const void *, size_t, int);
    if (!real) real = dlsym(RTLD_NEXT, "send");
    ssize_t result = real(fd, buf, count, flags);
    if (!in_hook) {
        int saved = errno;
        size_t written = result > 0 ? (size_t)result : 0;
        emit("SEND", fd, result, result < 0 ? saved : 0, count, written ? buf : NULL, written);
        errno = saved;
    }
    return result;
}

ssize_t sendmsg(int fd, const struct msghdr *msg, int flags) {
    static ssize_t (*real)(int, const struct msghdr *, int);
    if (!real) real = dlsym(RTLD_NEXT, "sendmsg");
    ssize_t result = real(fd, msg, flags);
    if (!in_hook) {
        int saved = errno;
        const struct iovec *iov = msg ? msg->msg_iov : NULL;
        size_t count = (msg && iov && msg->msg_iovlen > 0) ? (size_t)msg->msg_iovlen : 0;
        emit_iov("SENDMSG", fd, result, saved, iov, count);
        errno = saved;
    }
    return result;
}

__attribute__((constructor)) static void init(void) {
    const char *path = getenv("SHIM_LOG");
    if (path) log_file = fopen(path, "a");
    const char *hold = getenv("SHIM_SYNC_HOLD_MS");
    if (hold) hold_ms = (unsigned)atoi(hold);
    const char *fail = getenv("SHIM_FAIL_FDATASYNC");
    if (fail) fail_at = atol(fail);
}
