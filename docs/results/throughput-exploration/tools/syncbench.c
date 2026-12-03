/* Exploration only: how long does it take to make one appended record durable,
 * using different I/O strategies? This is a scratch measurement tool for the
 * throughput exploration. It is not part of the repository or its tests.
 *
 *   gcc -O2 -o syncbench syncbench.c && ./syncbench DIR SIZE ITERS
 *
 * Each row times one "commit" of BATCH records of SIZE bytes. A batch of 1 is
 * the store's behaviour when a single writer is active; larger batches show
 * what sharing one sync buys. Numbers describe this machine's disk only.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static double now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1e6 + ts.tv_nsec / 1e3;
}

static int cmp_double(const void *a, const void *b) {
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}

static void sync_dir(const char *dir) {
    int fd = open(dir, O_RDONLY | O_DIRECTORY);
    if (fd >= 0) {
        fsync(fd);
        close(fd);
    }
}

static void die(const char *what) {
    fprintf(stderr, "syncbench: %s: %s\n", what, strerror(errno));
    exit(1);
}

/* Writes `total` zero bytes so the file has a fixed size before the timed part. */
static void prefill_zeros(const char *path, off_t total) {
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) die("open prefill");
    static char zeros[1 << 20];
    for (off_t done = 0; done < total;) {
        off_t chunk = total - done < (off_t)sizeof zeros ? total - done : (off_t)sizeof zeros;
        if (write(fd, zeros, chunk) != chunk) die("write prefill");
        done += chunk;
    }
    if (fsync(fd)) die("fsync prefill");
    close(fd);
}

typedef int (*strategy)(const char *path, const unsigned char *buf, int size, int batch,
                        int warmup, int iters, double *us);

/* Append with write(). `sync_mode` 0 none, 1 fdatasync, 2 fsync. `odsync` adds O_DSYNC. */
static int append_strategy(const char *path, const unsigned char *buf, int size, int batch,
                           int warmup, int iters, double *us, int sync_mode, int odsync) {
    int flags = O_WRONLY | O_APPEND | O_CREAT | O_TRUNC | (odsync ? O_DSYNC : 0);
    int fd = open(path, flags, 0644);
    if (fd < 0) return -1;
    sync_dir(".");
    for (int i = -warmup; i < iters; i++) {
        double start = now_us();
        for (int b = 0; b < batch; b++)
            if (write(fd, buf, size) != size) die("write");
        if (sync_mode == 1 && fdatasync(fd)) die("fdatasync");
        if (sync_mode == 2 && fsync(fd)) die("fsync");
        if (i >= 0) us[i] = now_us() - start;
    }
    close(fd);
    return 0;
}

/* Overwrite a fixed slot in a file that already has its final size, then sync. */
static int fixed_strategy(const char *path, const unsigned char *buf, int size, int batch,
                          int warmup, int iters, double *us, int odsync, int fallocate_only) {
    off_t total = (off_t)(warmup + iters) * batch * size;
    if (fallocate_only) {
        int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) die("open fallocate");
        if (fallocate(fd, 0, 0, total)) die("fallocate");
        close(fd);
    } else {
        prefill_zeros(path, total);
    }
    int fd = open(path, O_RDWR | (odsync ? O_DSYNC : 0));
    if (fd < 0) return -1;
    off_t offset = 0;
    for (int i = -warmup; i < iters; i++) {
        double start = now_us();
        for (int b = 0; b < batch; b++) {
            ssize_t n = pwrite(fd, buf, size, offset);
            if (n != size) die("pwrite");
            offset += size;
        }
        if (!odsync && fdatasync(fd)) die("fdatasync fixed");
        if (i >= 0) us[i] = now_us() - start;
    }
    close(fd);
    return 0;
}

/* Store through a shared mapping, then make the range durable with msync. */
static int mmap_strategy(const char *path, const unsigned char *buf, int size, int batch,
                         int warmup, int iters, double *us, int do_msync, int prefilled) {
    off_t total = (off_t)(warmup + iters) * batch * size;
    long page = sysconf(_SC_PAGESIZE);
    if (prefilled) {
        prefill_zeros(path, total);
    } else {
        int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) die("open mmap");
        if (ftruncate(fd, total)) die("ftruncate");
        close(fd);
    }
    int fd = open(path, O_RDWR);
    if (fd < 0) die("open mmap rw");
    unsigned char *map = mmap(NULL, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (map == MAP_FAILED) die("mmap");
    off_t offset = 0;
    for (int i = -warmup; i < iters; i++) {
        double start = now_us();
        for (int b = 0; b < batch; b++) {
            memcpy(map + offset, buf, size);
            offset += size;
        }
        if (do_msync) {
            off_t begin = offset - (off_t)batch * size;
            off_t aligned = begin - begin % page;
            if (msync(map + aligned, offset - aligned, MS_SYNC)) die("msync");
        }
        if (i >= 0) us[i] = now_us() - start;
    }
    munmap(map, total);
    close(fd);
    return 0;
}

#define WRAP(name, body)                                                             \
    static int name(const char *path, const unsigned char *buf, int size, int batch, \
                    int warmup, int iters, double *us) body

WRAP(append_nosync, { return append_strategy(path, buf, size, batch, warmup, iters, us, 0, 0); })
WRAP(append_fdatasync, { return append_strategy(path, buf, size, batch, warmup, iters, us, 1, 0); })
WRAP(append_fsync, { return append_strategy(path, buf, size, batch, warmup, iters, us, 2, 0); })
WRAP(append_odsync, { return append_strategy(path, buf, size, batch, warmup, iters, us, 0, 1); })
WRAP(fixed_zeros_fdatasync, { return fixed_strategy(path, buf, size, batch, warmup, iters, us, 0, 0); })
WRAP(fixed_zeros_fdatasync64, { return fixed_strategy(path, buf, size, batch, warmup, iters, us, 0, 0); })
WRAP(fixed_zeros_odsync, { return fixed_strategy(path, buf, size, batch, warmup, iters, us, 1, 0); })
WRAP(fixed_fallocate_fdatasync, { return fixed_strategy(path, buf, size, batch, warmup, iters, us, 0, 1); })
WRAP(mmap_nosync, { return mmap_strategy(path, buf, size, batch, warmup, iters, us, 0, 0); })
WRAP(mmap_msync_growing, { return mmap_strategy(path, buf, size, batch, warmup, iters, us, 1, 0); })
WRAP(mmap_msync_prefilled, { return mmap_strategy(path, buf, size, batch, warmup, iters, us, 1, 1); })

/* O_DIRECT|O_DSYNC append: the buffer must be aligned, so use a private copy. */
static int append_odirect_odsync(const char *path, const unsigned char *buf, int size, int batch,
                                 int warmup, int iters, double *us) {
    void *aligned;
    /* ext4 asks for alignment to its 4 KiB block size, not the device's 512 B. */
    size_t unit = ((size_t)size + 4095) & ~(size_t)4095;
    if (posix_memalign(&aligned, 4096, unit)) die("memalign");
    memset(aligned, 0, unit);
    memcpy(aligned, buf, size);
    int fd = open(path, O_WRONLY | O_APPEND | O_CREAT | O_TRUNC | O_DIRECT | O_DSYNC, 0644);
    if (fd < 0) return -1;
    for (int i = -warmup; i < iters; i++) {
        double start = now_us();
        for (int b = 0; b < batch; b++) {
            if (write(fd, aligned, unit) != (ssize_t)unit) {
                int saved = errno;
                close(fd);
                free(aligned);
                errno = saved;
                return -1;
            }
        }
        if (i >= 0) us[i] = now_us() - start;
    }
    close(fd);
    free(aligned);
    return 0;
}

static void report(const char *name, int size, int batch, double *us, int n) {
    qsort(us, n, sizeof *us, cmp_double);
    double sum = 0;
    for (int i = 0; i < n; i++) sum += us[i];
    double mean = sum / n;
    printf("| %s | %d | %d | %.1f | %.1f | %.1f | %.1f | %.0f |\n", name, size, batch,
           us[n / 2], us[n * 99 / 100], us[n - 1], mean, batch * 1e6 / mean);
}

int main(int argc, char **argv) {
    if (argc != 4) {
        fprintf(stderr, "usage: syncbench DIR SIZE ITERS\n");
        return 2;
    }
    const char *dir = argv[1];
    int size = atoi(argv[2]);
    int iters = atoi(argv[3]);
    int warmup = iters / 10 < 50 ? iters / 10 : 50;
    unsigned char *buf = malloc(size);
    for (int i = 0; i < size; i++) buf[i] = (unsigned char)(i * 131 + 7);
    double *us = malloc(iters * sizeof *us);
    struct { const char *name; strategy fn; int batch; } rows[] = {
        {"append, no sync", append_nosync, 1},
        {"append + fdatasync", append_fdatasync, 1},
        {"append + fsync", append_fsync, 1},
        {"append + fdatasync, 8 per sync", append_fdatasync, 8},
        {"append + fdatasync, 64 per sync", append_fdatasync, 64},
        {"append, O_DSYNC", append_odsync, 1},
        {"append, O_DIRECT|O_DSYNC", append_odirect_odsync, 1},
        {"fixed-size pwrite + fdatasync", fixed_zeros_fdatasync, 1},
        {"fixed-size pwrite + fdatasync, 64 per sync", fixed_zeros_fdatasync64, 64},
        {"fixed-size pwrite, O_DSYNC", fixed_zeros_odsync, 1},
        {"fallocate pwrite + fdatasync", fixed_fallocate_fdatasync, 1},
        {"mmap store, no msync", mmap_nosync, 1},
        {"mmap store + msync, growing file", mmap_msync_growing, 1},
        {"mmap store + msync, fixed-size file", mmap_msync_prefilled, 1},
    };
    if (chdir(dir)) die("chdir");
    printf("| strategy | record bytes | records per sync | p50 us | p99 us | max us | mean us | records/s, serial |\n");
    printf("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n");
    for (size_t r = 0; r < sizeof rows / sizeof rows[0]; r++) {
        char path[64];
        snprintf(path, sizeof path, "syncbench-%zu.bin", r);
        unlink(path);
        int rc = rows[r].fn(path, buf, size, rows[r].batch, warmup, iters, us);
        if (rc != 0) {
            printf("| %s | %d | %d | not supported here (%s) | | | | |\n", rows[r].name, size,
                   rows[r].batch, strerror(errno));
        } else {
            report(rows[r].name, size, rows[r].batch, us, iters);
        }
        unlink(path);
    }
    free(buf);
    free(us);
    return 0;
}
