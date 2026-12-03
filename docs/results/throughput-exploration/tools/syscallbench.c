/* Exploration only: what does one system call cost on this machine? The store's
 * socket path is a handful of calls per request, so this sets the floor for
 * requests per second that one connection thread can handle. Scratch tool.
 *
 *   gcc -O2 -o syscallbench syscallbench.c && ./syscallbench
 */
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
#include <linux/futex.h>

static double now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1e9 + ts.tv_nsec;
}

static void report(const char *name, int calls, double elapsed) {
    printf("| %s | %d | %.0f | %.2f |\n", name, calls, calls * 1e9 / elapsed, elapsed / calls / 1e3);
}

int main(void) {
    printf("| call | calls made | calls per second, one thread | microseconds per call |\n");
    printf("| --- | ---: | ---: | ---: |\n");

    /* vDSO, not a system call: the timing floor of the measurement itself. */
    int rounds = 20000000;
    double start = now_ns();
    volatile long sink = 0;
    for (int i = 0; i < rounds; i++) sink += getpid() == 0;
    double elapsed = now_ns() - start;
    report("getpid (cheapest call)", rounds, elapsed);

    int fd = open("/dev/null", O_WRONLY);
    rounds = 500000;
    char small[64];
    memset(small, 'x', sizeof small);
    start = now_ns();
    for (int i = 0; i < rounds; i++) sink += write(fd, small, sizeof small) == 0;
    report("write 64 bytes to /dev/null", rounds, now_ns() - start);
    close(fd);

    int tcp = socket(AF_INET, SOCK_STREAM, 0);
    struct timeval timeout = {5, 0};
    rounds = 1000000;
    start = now_ns();
    for (int i = 0; i < rounds; i++)
        sink += setsockopt(tcp, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout) != 0;
    report("setsockopt socket send timeout", rounds, now_ns() - start);
    close(tcp);

    int pair[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, pair) != 0) {
        perror("socketpair");
        return 1;
    }
    rounds = 200000;
    char buffer[4096];
    start = now_ns();
    for (int i = 0; i < rounds; i++) {
        sink += send(pair[0], small, 32, 0) == 0;
        sink += recv(pair[1], buffer, sizeof buffer, 0) == 0;
    }
    report("send, then recv, on a socket pair (two calls per round)", rounds, now_ns() - start);
    close(pair[0]);
    close(pair[1]);

    int futex_word = 0;
    rounds = 1000000;
    start = now_ns();
    for (int i = 0; i < rounds; i++)
        sink += syscall(SYS_futex, &futex_word, FUTEX_WAKE, 1, NULL, NULL, 0) < 0;
    report("futex wake with no waiter", rounds, now_ns() - start);

    (void)sink;
    return 0;
}
