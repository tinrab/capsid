/* Application-only probe for real glibc and shellless image compatibility. */
#define _GNU_SOURCE
#include <errno.h>
#include <gnu/libc-version.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/xattr.h>
#include <unistd.h>

static volatile sig_atomic_t stopped;
static void stop(int signal_number) { stopped = signal_number; }

static int metadata(void) {
  struct stat source, copy, link;
  char value[128];
  const char *path = "/capsid-compat-metadata";
  if (stat(path, &source) || stat("/capsid-compat-hardlink", &copy) ||
      lstat("/capsid-compat-symlink", &link)) {
    perror("metadata stat");
    return 31;
  }
  ssize_t length = getxattr(path, "user.capsid", value, sizeof(value));
  if (length < 0) {
    perror("metadata xattr");
    return 32;
  }
  if (length != 9 || memcmp(value, "preserved", 9) ||
      source.st_uid != 1001 || source.st_gid != 1002 ||
      (source.st_mode & 07777) != 0644 || source.st_mtime != 0 ||
      source.st_ino != copy.st_ino || source.st_nlink != 2 ||
      !S_ISLNK(link.st_mode)) {
    fprintf(stderr, "metadata mismatch: uid=%lu gid=%lu mode=%o mtime=%lld links=%lu\n",
            (unsigned long)source.st_uid, (unsigned long)source.st_gid,
            (unsigned int)(source.st_mode & 07777), (long long)source.st_mtime,
            (unsigned long)source.st_nlink);
    return 33;
  }
  puts("METADATA_PRESERVED");
  return 0;
}

int main(int argc, char **argv) {
  const char *mode = argc > 1 ? argv[1] : "finite";
  char directory[4096];
  if (!getcwd(directory, sizeof(directory))) {
    perror("getcwd");
    return 30;
  }
  printf("libc=glibc-%s\nuid=%lu\ngid=%lu\ncwd=%s\nshell=%s\nagent=%s\n",
         gnu_get_libc_version(), (unsigned long)getuid(), (unsigned long)getgid(),
         directory, access("/bin/sh", F_OK) == 0 ? "present" : "absent",
         access("/sbin/capsid-agent", F_OK) == 0 ? "present" : "absent");
  if (!strcmp(mode, "finite")) {
    puts("COMPAT_WORKS");
    return 0;
  }
  if (!strcmp(mode, "metadata")) return metadata();
  if (!strcmp(mode, "read")) {
    FILE *file = fopen("capsid-compat-state", "r");
    char value[128];
    if (!file || !fgets(value, sizeof(value), file)) {
      perror("read private state");
      if (file) fclose(file);
      return 34;
    }
    fclose(file);
    printf("state=%s", value);
    return 0;
  }
  if (!strcmp(mode, "long")) {
    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = stop;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGTERM, &action, NULL)) return 35;
    FILE *file = fopen("capsid-compat-state", "w");
    if (!file) { perror("write private state"); return 36; }
    const char *label = getenv("CAPSID_COMPAT_LABEL");
    if (fprintf(file, "%s\n", label ? label : "initial") < 0 || fflush(file) ||
        fsync(fileno(file)) || fclose(file)) return 37;
    puts("COMPAT_STARTED");
    fflush(stdout);
    /* Block TERM around the condition check so a signal cannot be lost before pause. */
    sigset_t blocked, previous;
    sigemptyset(&blocked);
    sigaddset(&blocked, SIGTERM);
    if (sigprocmask(SIG_BLOCK, &blocked, &previous)) return 38;
    while (!stopped) sigsuspend(&previous);
    puts("COMPAT_STOPPED");
    return 23;
  }
  fprintf(stderr, "unknown compatibility probe mode\n");
  return 39;
}
