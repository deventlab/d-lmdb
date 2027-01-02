// Breaks the Raft log on purpose: its writes are reported as saved, but may only be in memory.
// Loaded with LD_PRELOAD. The power-loss test must then find lost writes.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

static int is_raft_log(const char *path) { return strstr(path, "/raft/") != NULL; }

static int skip(int fd) {
    char link[64], path[PATH_MAX];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n < 0) return 0;
    path[n] = 0;
    return is_raft_log(path);
}

#define SYNC(name)                                                   \
    int name(int fd) {                                               \
        static int (*real)(int);                                     \
        if (!real) real = (int (*)(int))dlsym(RTLD_NEXT, #name);     \
        return skip(fd) ? 0 : real(fd);                              \
    }
SYNC(fsync)
SYNC(fdatasync)

// LMDB ends a commit with a write to a file opened with O_DSYNC.
#define OPEN(name)                                                                     \
    int name(const char *path, int flags, ...) {                                       \
        static int (*real)(const char *, int, ...);                                    \
        if (!real) real = (int (*)(const char *, int, ...))dlsym(RTLD_NEXT, #name);    \
        va_list args;                                                                  \
        va_start(args, flags);                                                         \
        mode_t mode = flags & (O_CREAT | __O_TMPFILE) ? va_arg(args, mode_t) : 0;      \
        va_end(args);                                                                  \
        if (is_raft_log(path)) flags &= ~O_SYNC;                                       \
        return real(path, flags, mode);                                                \
    }
OPEN(open)
OPEN(open64)
