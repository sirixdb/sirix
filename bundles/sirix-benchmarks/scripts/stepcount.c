// Counts the user-space instructions that one thread executes between two marks, without a performance
// counter, which hosted virtual machines do not offer. Linux on x86-64 and AArch64.
//
//   cc -O2 -o stepcount stepcount.c && ./stepcount java ... VectorWidthBenchmark count width256 '.*'
//
// The traced program marks a window with the system calls getpriority(1234, id) and
// getpriority(1235, id), which change nothing. For each window one line "STEPS id instructions" goes to
// standard error. The thread is single-stepped inside a window only, at some 30 microseconds a step.
#define _GNU_SOURCE
#include <elf.h>
#include <errno.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <signal.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/prctl.h>
#include <sys/ptrace.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/user.h>
#include <sys/wait.h>
#include <linux/ptrace.h>  // after sys/ptrace.h: the C library declares the same names
#include <unistd.h>

enum { WINDOW_START = 1234, WINDOW_END = 1235 };

static void run_traced(char **command) {
  struct sock_filter filter[] = {
      BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
      BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, SYS_getpriority, 0, 1),
      BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_TRACE),
      BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW)};
  struct sock_fprog program = {4, filter};
  ptrace(PTRACE_TRACEME, 0, 0, 0);
  raise(SIGSTOP);
  prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0);
  if (prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &program)) {
    _exit(126);
  }
  execvp(command[0], command);
  _exit(127);
}

// Whether the thread stands before the system call that ends the window; its id goes to *id.
static int at_window_end(pid_t thread, struct user_regs_struct *registers, long *id) {
#if defined(__x86_64__)
  long number = registers->rax, mark = registers->rdi, code = ptrace(PTRACE_PEEKTEXT, thread, registers->rip, 0);
  int is_call = (code & 0xffff) == 0x050f;
  *id = registers->rsi;
#else
  long number = registers->regs[8], mark = registers->regs[0], code = ptrace(PTRACE_PEEKTEXT, thread, registers->pc, 0);
  int is_call = (code & 0xffffffff) == 0xd4000001;
  *id = registers->regs[1];
#endif
  return is_call && number == SYS_getpriority && (int) mark == WINDOW_END;
}

// A pushf inside a window saves the trap flag and a popf behind it brings the flag back, after which
// every instruction would trap for the rest of the run.
static void clear_trap_flag(pid_t thread) {
#if defined(__x86_64__)
  struct user_regs_struct registers;
  struct iovec view = {&registers, sizeof registers};
  if (ptrace(PTRACE_GETREGSET, thread, NT_PRSTATUS, &view) == 0) {
    registers.eflags &= ~0x100UL;
    ptrace(PTRACE_SETREGSET, thread, NT_PRSTATUS, &view);
  }
#else
  (void) thread;
#endif
}

int main(int count, char **arguments) {
  if (count < 2) {
    fprintf(stderr, "usage: stepcount command...\n");
    return 2;
  }
  pid_t child = fork();
  if (child == 0) {
    run_traced(arguments + 1);
  }
  int status, exit_code = 0;
  pid_t stepping = 0;
  long steps = 0;
  waitpid(child, &status, 0);
  ptrace(PTRACE_SETOPTIONS, child, 0,
         PTRACE_O_TRACECLONE | PTRACE_O_TRACESECCOMP | PTRACE_O_TRACEEXEC | PTRACE_O_EXITKILL);
  ptrace(PTRACE_CONT, child, 0, 0);
  for (pid_t thread; (thread = waitpid(-1, &status, __WALL)) >= 0;) {
    if (WIFEXITED(status) || WIFSIGNALED(status)) {
      if (thread == child) {
        exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
      }
      continue;
    }
    int signal = WSTOPSIG(status), deliver = 0;
    if (status >> 8 == (SIGTRAP | (PTRACE_EVENT_SECCOMP << 8))) {
      struct ptrace_syscall_info call;
      if (ptrace(PTRACE_GET_SYSCALL_INFO, thread, sizeof call, &call) > 0 && call.op == PTRACE_SYSCALL_INFO_SECCOMP
          && call.seccomp.args[0] == WINDOW_START) {
        stepping = thread;
        steps = 0;
      }
    } else if (signal == SIGTRAP) {
      if (thread == stepping) {
        steps++;
      } else if (status >> 16 == 0) {
        clear_trap_flag(thread);
      }
    } else if (signal != SIGSTOP) {
      deliver = signal;
    }
    if (thread == stepping) {
      struct user_regs_struct registers;
      struct iovec view = {&registers, sizeof registers};
      long id;
      ptrace(PTRACE_GETREGSET, thread, NT_PRSTATUS, &view);
      if (at_window_end(thread, &registers, &id)) {
        fprintf(stderr, "STEPS %ld %ld\n", id, steps);
        stepping = 0;
        clear_trap_flag(thread);
      } else {
        ptrace(PTRACE_SINGLESTEP, thread, 0, deliver);
        continue;
      }
    }
    ptrace(PTRACE_CONT, thread, 0, deliver);
  }
  return exit_code;
}
