/*
 * Records what a process does to the files below LOSS_ROOT, in order, into LOSS_LOG, so that PowerLoss
 * can build the states a power loss may leave. Nothing is forced to the device: a record says that the
 * process asked for it.
 *
 * gcc -shared -fPIC -O2 -o recorder.so recorder.c -ldl -lpthread
 * LD_PRELOAD=recorder.so LOSS_ROOT=/dir/ LOSS_LOG=/other/log java ...
 *
 * Record: one byte kind, u32 length of the path, u64 offset, u64 length of the data, path, data.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static int out = -1;
static const char *root;
static size_t root_length;

#define REAL(type, name, ...) \
  static type (*real)(__VA_ARGS__); \
  if (!real) real = (type (*)(__VA_ARGS__)) dlsym(RTLD_NEXT, name)

static ssize_t plain_write(int fd, const void *data, size_t length) {
  REAL(ssize_t, "write", int, const void *, size_t);
  size_t done = 0;
  while (done < length) {
    ssize_t n = real(fd, (const char *) data + done, length - done);
    if (n < 0) {
      if (errno == EINTR) continue;
      abort();
    }
    done += n;
  }
  return done;
}

__attribute__((constructor)) static void start(void) {
  root = getenv("LOSS_ROOT");
  const char *log = getenv("LOSS_LOG");
  if (!root || !log) { root = NULL; return; }
  root_length = strlen(root);
  out = open(log, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
}

static int below(const char *path) {
  return root && path && strncmp(path, root, root_length) == 0;
}

static int path_of(int fd, char *path) {
  char link[64];
  snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
  ssize_t n = readlink(link, path, 4095);
  if (n <= 0) return 0;
  path[n] = 0;
  return below(path) && !strstr(path, " (deleted)");
}

/* A write through a file opened with O_DSYNC is durable when it returns. */
static char kind_of(int fd) {
  return fcntl(fd, F_GETFL) & O_DSYNC ? 'S' : 'W';
}

static void note(char kind, const char *path, uint64_t offset, const void *data, uint64_t length) {
  char head[21];
  uint32_t n = strlen(path);
  head[0] = kind;
  memcpy(head + 1, &n, 4);
  memcpy(head + 5, &offset, 8);
  memcpy(head + 13, &length, 8);
  int error = errno;
  plain_write(out, head, 21);
  plain_write(out, path, n);
  if (length) plain_write(out, data, length);
  errno = error;
}

ssize_t pwrite64(int fd, const void *data, size_t length, off64_t offset) {
  REAL(ssize_t, "pwrite64", int, const void *, size_t, off64_t);
  char path[4096];
  if (!root || !path_of(fd, path)) return real(fd, data, length, offset);
  pthread_mutex_lock(&lock);
  ssize_t n = real(fd, data, length, offset);
  if (n > 0) note(kind_of(fd), path, offset, data, n);
  pthread_mutex_unlock(&lock);
  return n;
}
ssize_t pwrite(int fd, const void *data, size_t length, off_t offset) { return pwrite64(fd, data, length, offset); }

ssize_t pwritev64(int fd, const struct iovec *parts, int count, off64_t offset) {
  ssize_t done = 0;
  for (int i = 0; i < count; i++) {
    if (!parts[i].iov_len) continue;
    ssize_t n = pwrite64(fd, parts[i].iov_base, parts[i].iov_len, offset + done);
    if (n < 0) return done ? done : n;
    done += n;
    if ((size_t) n < parts[i].iov_len) break;
  }
  return done;
}
ssize_t pwritev(int fd, const struct iovec *parts, int count, off_t offset) { return pwritev64(fd, parts, count, offset); }

ssize_t write(int fd, const void *data, size_t length) {
  REAL(ssize_t, "write", int, const void *, size_t);
  char path[4096];
  if (!root || fd <= 2 || !path_of(fd, path)) return real(fd, data, length);
  pthread_mutex_lock(&lock);
  ssize_t n = real(fd, data, length);
  if (n > 0) note(kind_of(fd), path, lseek64(fd, 0, SEEK_CUR) - n, data, n);
  pthread_mutex_unlock(&lock);
  return n;
}

ssize_t writev(int fd, const struct iovec *parts, int count) {
  ssize_t done = 0;
  for (int i = 0; i < count; i++) {
    if (!parts[i].iov_len) continue;
    ssize_t n = write(fd, parts[i].iov_base, parts[i].iov_len);
    if (n < 0) return done ? done : n;
    done += n;
    if ((size_t) n < parts[i].iov_len) break;
  }
  return done;
}

/* Bytes written while a force runs are not in it, so the record comes before the call would return. */
static int force(int fd) {
  char path[4096];
  if (!root || !path_of(fd, path)) return 0;
  pthread_mutex_lock(&lock);
  note('F', path, 0, NULL, 0);
  pthread_mutex_unlock(&lock);
  return 0;
}
int fsync(int fd) { return force(fd); }
int fdatasync(int fd) { return force(fd); }

int ftruncate64(int fd, off64_t length) {
  REAL(int, "ftruncate64", int, off64_t);
  char path[4096];
  if (!root || !path_of(fd, path)) return real(fd, length);
  pthread_mutex_lock(&lock);
  int r = real(fd, length);
  if (!r) note('T', path, length, NULL, 0);
  pthread_mutex_unlock(&lock);
  return r;
}
int ftruncate(int fd, off_t length) { return ftruncate64(fd, length); }

int posix_fallocate64(int fd, off64_t offset, off64_t length) {
  REAL(int, "posix_fallocate64", int, off64_t, off64_t);
  char path[4096];
  if (!root || !path_of(fd, path)) return real(fd, offset, length);
  pthread_mutex_lock(&lock);
  int r = real(fd, offset, length);
  if (!r) note('A', path, offset + length, NULL, 0);
  pthread_mutex_unlock(&lock);
  return r;
}
int posix_fallocate(int fd, off_t offset, off_t length) { return posix_fallocate64(fd, offset, length); }
int fallocate64(int fd, int mode, off64_t offset, off64_t length) {
  REAL(int, "fallocate64", int, int, off64_t, off64_t);
  char path[4096];
  if (!root || !path_of(fd, path)) return real(fd, mode, offset, length);
  if (mode) { errno = EOPNOTSUPP; return -1; }
  pthread_mutex_lock(&lock);
  int r = real(fd, mode, offset, length);
  if (!r) note('A', path, offset + length, NULL, 0);
  pthread_mutex_unlock(&lock);
  return r;
}
int fallocate(int fd, int mode, off_t offset, off_t length) { return fallocate64(fd, mode, offset, length); }

static void opened(const char *path, int flags, int there, int fd) {
  if (fd >= 0 && below(path)) {
    if (!there) note('C', path, 0, NULL, 0);
    else if (flags & O_TRUNC) note('T', path, 0, NULL, 0);
  }
}

static int opening(const char *name, const char *path, int flags, mode_t mode) {
  int (*real)(const char *, int, ...) = (int (*)(const char *, int, ...)) dlsym(RTLD_NEXT, name);
  if (!below(path) || !(flags & (O_CREAT | O_TRUNC))) return real(path, flags, mode);
  pthread_mutex_lock(&lock);
  struct stat st;
  int there = !stat(path, &st);
  int fd = real(path, flags, mode);
  opened(path, flags, there, fd);
  pthread_mutex_unlock(&lock);
  return fd;
}

#define MODE() \
  mode_t mode = 0; \
  if (flags & O_CREAT) { va_list a; va_start(a, flags); mode = va_arg(a, int); va_end(a); }

int open(const char *path, int flags, ...) { MODE(); return opening("open", path, flags, mode); }
int open64(const char *path, int flags, ...) { MODE(); return opening("open64", path, flags, mode); }

static int names(const char *name, const char *from, const char *to) {
  int (*real)(const char *, const char *) = (int (*)(const char *, const char *)) dlsym(RTLD_NEXT, name);
  if (!below(from) && !below(to)) return real(from, to);
  pthread_mutex_lock(&lock);
  int r = real(from, to);
  if (!r) note(name[0] == 'l' ? 'L' : 'R', from, 0, to, strlen(to));
  pthread_mutex_unlock(&lock);
  return r;
}
int rename(const char *from, const char *to) { return names("rename", from, to); }
int link(const char *from, const char *to) { return names("link", from, to); }

static int one(const char *name, char kind, const char *path) {
  int (*real)(const char *) = (int (*)(const char *)) dlsym(RTLD_NEXT, name);
  if (!below(path)) return real(path);
  pthread_mutex_lock(&lock);
  int r = real(path);
  if (!r) note(kind, path, 0, NULL, 0);
  pthread_mutex_unlock(&lock);
  return r;
}
int unlink(const char *path) { return one("unlink", 'U', path); }
int rmdir(const char *path) { return one("rmdir", 'U', path); }
int remove(const char *path) { return one("remove", 'U', path); }

int mkdir(const char *path, mode_t mode) {
  REAL(int, "mkdir", const char *, mode_t);
  if (!below(path)) return real(path, mode);
  pthread_mutex_lock(&lock);
  int r = real(path, mode);
  if (!r) note('D', path, 0, NULL, 0);
  pthread_mutex_unlock(&lock);
  return r;
}

/* Copies inside the kernel would pass by; the JDK falls back to read and write. */
ssize_t copy_file_range(int in, off64_t *from, int to, off64_t *at, size_t length, unsigned flags) {
  errno = ENOSYS;
  return -1;
}
ssize_t sendfile64(int to, int in, off64_t *at, size_t count) {
  errno = EINVAL;
  return -1;
}
