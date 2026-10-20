/* Application-only filesystem probe; never apply image metadata on the host. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <sys/types.h>
#include <sys/xattr.h>
#include <unistd.h>

int main(int argc, char **argv) {
  if (argc == 2 && !strcmp(argv[1], "identity")) {
    printf("{\"uid\":%lu,\"euid\":%lu,\"gid\":%lu,\"egid\":%lu}\n",
           (unsigned long)getuid(), (unsigned long)geteuid(),
           (unsigned long)getgid(), (unsigned long)getegid());
    return 0;
  }
  if (argc == 3 && !strcmp(argv[1], "stat")) {
    struct stat value;
    if (lstat(argv[2], &value)) {
      perror("lstat");
      return 21;
    }
    printf("{\"uid\":%lu,\"gid\":%lu,\"mode\":%u,\"mtime_sec\":%lld,"
           "\"mtime_nsec\":%ld,\"nlink\":%lu,\"ino\":%llu,\"major\":%u,\"minor\":%u}\n",
           (unsigned long)value.st_uid, (unsigned long)value.st_gid,
           (unsigned int)value.st_mode, (long long)value.st_mtim.tv_sec,
           value.st_mtim.tv_nsec, (unsigned long)value.st_nlink,
           (unsigned long long)value.st_ino, major(value.st_rdev), minor(value.st_rdev));
    return 0;
  }
  if (argc == 4 && !strcmp(argv[1], "xattr")) {
    unsigned char value[65536];
    ssize_t length = lgetxattr(argv[2], argv[3], value, sizeof(value));
    if (length < 0) {
      perror("lgetxattr");
      return 22;
    }
    for (ssize_t index = 0; index < length; index++)
      printf("%02x", value[index]);
    puts("");
    return 0;
  }
  if (argc == 3 && !strcmp(argv[1], "read")) {
    unsigned char value[64];
    int file = open(argv[2], O_RDONLY | O_CLOEXEC);
    if (file < 0) {
      perror("open");
      return 23;
    }
    ssize_t length = read(file, value, sizeof(value));
    int saved = errno;
    close(file);
    if (length < 0) {
      errno = saved;
      perror("read");
      return 24;
    }
    return fwrite(value, 1, (size_t)length, stdout) == (size_t)length ? 0 : 25;
  }
  fputs("expected identity, stat FILE, xattr FILE NAME, or read FILE\n", stderr);
  return 2;
}
