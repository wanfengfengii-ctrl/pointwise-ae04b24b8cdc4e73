/* Optional independent I/O auditor for observation_ledger.
 *
 * Build:  gcc -shared -fPIC -o io_trace.so tools/io_trace.c -ldl
 * Run:    OL_TRACE_DIR=/path/to/store OL_TRACE_OUT=/tmp/trace.log \
 *           LD_PRELOAD=./io_trace.so python3 -B scripts/query_cli.py \
 *             /path/to/store 0 2000000 3,17,22
 *
 * Every read/pread* returning bytes from an fd whose /proc/self/fd target
 * lives under OL_TRACE_DIR is appended to OL_TRACE_OUT as one line.  Summing
 * the reported byte counts gives a grader-style measurement of bytes read
 * from the data files by the query process.
 *
 * This is a development/verification helper; the ledger itself does not use
 * it and depends only on the Python standard library.
 */

#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static ssize_t (*real_read)(int, void *, size_t) = NULL;
static ssize_t (*real_pread)(int, void *, size_t, off_t) = NULL;
static ssize_t (*real_pread64)(int, void *, size_t, off_t) = NULL;

static char trace_dir[4096];
static FILE *trace_out = NULL;
static int initialized = 0;

static void tracer_init(void) {
    if (initialized) return;
    initialized = 1;
    real_read = dlsym(RTLD_NEXT, "read");
    real_pread = dlsym(RTLD_NEXT, "pread");
    real_pread64 = dlsym(RTLD_NEXT, "pread64");
    const char *dir = getenv("OL_TRACE_DIR");
    if (dir != NULL) {
        snprintf(trace_dir, sizeof(trace_dir), "%s", dir);
    }
    const char *out = getenv("OL_TRACE_OUT");
    if (out != NULL) {
        trace_out = fopen(out, "w");
    }
}

static int fd_under_trace_dir(int fd) {
    if (trace_dir[0] == '\0') return 0;
    char proc_path[64];
    char link[4100];
    snprintf(proc_path, sizeof(proc_path), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(proc_path, link, sizeof(link) - 1);
    if (n <= 0) return 0;
    link[n] = '\0';
    size_t dir_len = strlen(trace_dir);
    if (strncmp(link, trace_dir, dir_len) != 0) return 0;
    return link[dir_len] == '/' || link[dir_len] == '\0';
}

static void account(const char *op, int fd, ssize_t bytes, off_t offset) {
    if (bytes > 0 && trace_out != NULL && fd_under_trace_dir(fd)) {
        if (offset < 0) {
            fprintf(trace_out, "%s fd=%d bytes=%zd\n", op, fd, bytes);
        } else {
            fprintf(trace_out, "%s fd=%d bytes=%zd off=%ld\n",
                    op, fd, bytes, (long)offset);
        }
        fflush(trace_out);
    }
}

ssize_t read(int fd, void *buf, size_t count) {
    tracer_init();
    ssize_t result = real_read(fd, buf, count);
    account("read", fd, result, -1);
    return result;
}

ssize_t pread(int fd, void *buf, size_t count, off_t offset) {
    tracer_init();
    ssize_t result = real_pread(fd, buf, count, offset);
    account("pread", fd, result, offset);
    return result;
}

ssize_t pread64(int fd, void *buf, size_t count, off_t offset) {
    tracer_init();
    ssize_t result = real_pread64(fd, buf, count, offset);
    account("pread64", fd, result, offset);
    return result;
}
