// Counts the user-space instructions one thread retires between two marker system calls.
// Usage: stepcount <command...>. The traced program marks a window with getpriority(1234, id) ... getpriority(1235, id).
#define _GNU_SOURCE
#include <errno.h>
#include <elf.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ptrace.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/user.h>
#include <sys/wait.h>
#include <unistd.h>
#include <linux/ptrace.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <sys/prctl.h>
#include <stddef.h>
static int info(pid_t t, struct ptrace_syscall_info *i){ return ptrace(PTRACE_GET_SYSCALL_INFO, t, sizeof *i, i) > 0; }
int main(int c, char **v){
  pid_t child = fork();
  if (!child) { ptrace(PTRACE_TRACEME,0,0,0); raise(SIGSTOP);
    struct sock_filter f[] = {BPF_STMT(BPF_LD|BPF_W|BPF_ABS, offsetof(struct seccomp_data, nr)), BPF_JUMP(BPF_JMP|BPF_JEQ|BPF_K, SYS_getpriority, 0, 1),
      BPF_STMT(BPF_RET|BPF_K, SECCOMP_RET_TRACE), BPF_STMT(BPF_RET|BPF_K, SECCOMP_RET_ALLOW)};
    struct sock_fprog p = {4, f}; prctl(PR_SET_NO_NEW_PRIVS,1,0,0,0); if (prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &p)) _exit(126);
    execvp(v[1], v+1); _exit(127); }
  int st; waitpid(child,&st,0);
  ptrace(PTRACE_SETOPTIONS, child, 0, PTRACE_O_TRACECLONE|PTRACE_O_TRACESECCOMP|PTRACE_O_TRACEEXEC|PTRACE_O_EXITKILL);
  ptrace(PTRACE_CONT, child, 0, 0);
  pid_t stepping = 0; long steps = 0; int code = 0;
  for (;;) {
    pid_t t = waitpid(-1, &st, __WALL);
    if (t < 0) break;
    if (WIFEXITED(st) || WIFSIGNALED(st)) { if (t == child) { code = WIFEXITED(st) ? WEXITSTATUS(st) : 128; } continue; }
    if (!WIFSTOPPED(st)) continue;
    int sig = WSTOPSIG(st), deliver = 0;
    if (st >> 8 == (SIGTRAP | (PTRACE_EVENT_SECCOMP << 8))) {
      struct ptrace_syscall_info i;
      if (info(t,&i) && i.op == PTRACE_SYSCALL_INFO_SECCOMP && i.seccomp.args[0] == 1234) { stepping = t; steps = 0; }
    } else if (sig == SIGTRAP) {
      if (t == stepping) steps++;
    } else if (sig != SIGSTOP) deliver = sig;
    if (t == stepping) {
      // A step over the end marker still executes it; look at the registers before it runs.
      struct user_regs_struct r; struct iovec io = {&r, sizeof r};
      ptrace(PTRACE_GETREGSET, t, NT_PRSTATUS, &io);
#if defined(__x86_64__)
      long nr = r.rax, a0 = r.rdi, a1 = r.rsi; errno = 0; long w = ptrace(PTRACE_PEEKTEXT, t, r.rip, 0); int sys = (w & 0xffff) == 0x050f;
#else
      long nr = r.regs[8], a0 = r.regs[0], a1 = r.regs[1]; errno = 0; long w = ptrace(PTRACE_PEEKTEXT, t, r.pc, 0); int sys = (w & 0xffffffff) == 0xd4000001;
#endif
      if (sys && nr == SYS_getpriority && (int) a0 == 1235) { fprintf(stderr, "STEPS %ld %ld\n", a1, steps); stepping = 0; ptrace(PTRACE_CONT, t, 0, deliver); }
      else ptrace(PTRACE_SINGLESTEP, t, 0, deliver);
    } else ptrace(PTRACE_CONT, t, 0, deliver);
  }
  return code;
}
