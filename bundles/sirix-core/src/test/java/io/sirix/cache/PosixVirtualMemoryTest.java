/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.utils.OS;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * MEM-106 and MEM-107/MEM-402 for the POSIX backend: the platform release advice, the re-charge
 * advice issued on macOS only, the OS page size, and failure reporting as a negative code that
 * never throws. The real release semantics on reserved memory are
 * {@code PlatformReleaseSemanticsTest}.
 */
final class PosixVirtualMemoryTest {

  private static final int EINVAL = 22;

  private static volatile int fakeResult;
  private static volatile int seenAdvice;

  static int fakeMadvise(final MemorySegment run, final long bytes, final int advice) {
    seenAdvice = advice;
    if (fakeResult == Integer.MIN_VALUE) {
      throw new IllegalStateException("injected madvise failure");
    }
    return fakeResult;
  }

  private static MethodHandle madvise() throws ReflectiveOperationException {
    return MethodHandles.lookup()
                        .findStatic(PosixVirtualMemoryTest.class, "fakeMadvise",
                            MethodType.methodType(int.class, MemorySegment.class, long.class, int.class));
  }

  private static void assumePosix() {
    assumeTrue(OS.isLinux() || OS.isMacOSX(), "the POSIX backend runs on Linux and macOS");
  }

  @Test
  @DisplayName("MEM-106: Linux releases with MADV_DONTNEED and macOS with MADV_FREE_REUSABLE, never MADV_DONTNEED")
  void theReleaseAdviceIsThePlatformsOwn() {
    assumePosix();
    assertEquals(OS.isMacOSX()
        ? 7
        : 4, PosixVirtualMemory.DISCARD_ADVICE);
  }

  @Test
  @DisplayName("MEM-106: re-charge advice is MADV_FREE_REUSE on macOS and no OS call on Linux")
  void reChargeAdviceIsIssuedOnMacOsOnly() {
    assumePosix();
    final VirtualMemory vm = VirtualMemory.forCurrentPlatform();
    final MemorySegment region = vm.reserve(4 * vm.osPageBytes());
    try {
      final long page = vm.osPageBytes();
      final MemorySegment run = region.asSlice(0L, page);
      run.set(ValueLayout.JAVA_LONG, 0L, 1L);
      assertTrue(vm.releaseRun(run));
      if (OS.isMacOSX()) {
        assertEquals(8, PosixVirtualMemory.REUSE_ADVICE);
      } else {
        assertEquals(PosixVirtualMemory.NO_ADVICE, PosixVirtualMemory.REUSE_ADVICE);
      }
      assertTrue(vm.recharge(run), "re-charge advice succeeds on a released run");
      // An unaligned run is refused by madvise on both platforms; on Linux the re-charge advice must
      // not reach the kernel at all, so it still succeeds there.
      final MemorySegment unaligned = region.asSlice(8L, page);
      assertEquals(!OS.isMacOSX(), vm.recharge(unaligned));
    } finally {
      vm.release(region);
    }
  }

  @Test
  @DisplayName("MEM-107/402: a refused release is reported and records the errno, here EINVAL for an unaligned run")
  void aRefusedReleaseReportsTheErrno() {
    assumePosix();
    final VirtualMemory vm = VirtualMemory.forCurrentPlatform();
    final MemorySegment region = vm.reserve(4 * vm.osPageBytes());
    try {
      assertFalse(vm.releaseRun(region.asSlice(8L, vm.osPageBytes())));
      assertEquals(EINVAL, ((VirtualMemory.ErrorCodes) vm).lastErrorCode(), "the errno is recorded");
    } finally {
      vm.release(region);
    }
  }

  @Test
  @DisplayName("MEM-107: a failing, throwing or unavailable madvise reports a negative code and never throws")
  void failuresAreReportedNotThrown() throws ReflectiveOperationException {
    final MemorySegment run = MemorySegment.ofArray(new long[512]);
    fakeResult = 0;
    assertEquals(0, PosixVirtualMemory.advise(madvise(), run, 4));
    assertEquals(4, seenAdvice, "the advice is passed through");
    fakeResult = -1;
    assertTrue(PosixVirtualMemory.advise(madvise(), run, 4) < 0, "a non-zero rc is a failure");
    fakeResult = Integer.MIN_VALUE;
    assertEquals(-1, PosixVirtualMemory.advise(madvise(), run, 4), "a throwing call is a failure with no code");
    assertEquals(-1, PosixVirtualMemory.advise(null, run, 4), "an unbound madvise is a failure with no code");
  }

  @Test
  @DisplayName("MEM-106: the macOS backend releases with MADV_FREE_REUSABLE and re-charges with MADV_FREE_REUSE")
  void theMacOsAdviceIsPassedThroughAndItsResultReported() throws ReflectiveOperationException {
    final VirtualMemory mac = new PosixVirtualMemory(madvise(), 7, 8);
    final MemorySegment run = MemorySegment.ofArray(new long[512]);
    fakeResult = 0;
    assertTrue(mac.releaseRun(run));
    assertEquals(7, seenAdvice);
    assertTrue(mac.recharge(run));
    assertEquals(8, seenAdvice, "re-charge issues MADV_FREE_REUSE");
    fakeResult = -1;
    assertFalse(mac.recharge(run), "failing re-charge advice is reported, MEM-107 (c) counts it");
    assertTrue(((VirtualMemory.ErrorCodes) mac).lastErrorCode() > 0, "and records a code");
  }

  @Test
  @DisplayName("MEM-106: the Linux backend releases with MADV_DONTNEED and re-charges without an OS call")
  void theLinuxBackendReChargesWithoutACall() throws ReflectiveOperationException {
    final VirtualMemory linux = new PosixVirtualMemory(madvise(), 4, PosixVirtualMemory.NO_ADVICE);
    final MemorySegment run = MemorySegment.ofArray(new long[512]);
    fakeResult = -1;
    seenAdvice = 0;
    assertTrue(linux.recharge(run), "no advice: nothing can fail");
    assertEquals(0, seenAdvice, "no madvise call");
    assertFalse(linux.releaseRun(run));
    assertEquals(4, seenAdvice);
  }

  @Test
  @DisplayName("MEM-104: the OS page size is a power of two of at least 4 KiB")
  void thePageSizeIsReadFromThePlatform() {
    assumePosix();
    final long page = VirtualMemory.forCurrentPlatform().osPageBytes();
    assertTrue(page >= 4096L && Long.bitCount(page) == 1, "page size " + page);
  }
}
