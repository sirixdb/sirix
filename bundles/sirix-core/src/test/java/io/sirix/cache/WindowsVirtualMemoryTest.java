/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-106 (Windows row) and MEM-107/MEM-402 for the Windows backend, on any OS: the kernel32 calls
 * are replaced by handles of the same types, so the release path's contract is checked where CI
 * runs. A release is {@code VirtualAlloc(MEM_RESET)} on exactly the run, never a decommit; success
 * is a non-null address; a failure is reported, never thrown, and records the {@code GetLastError}
 * code, or {@code 1} when none is available; re-charge needs no OS call.
 */
final class WindowsVirtualMemoryTest {

  private static final long MEM_RESET = 0x80000L;
  private static final long MEM_DECOMMIT = 0x4000L;

  private static volatile boolean allocSucceeds;
  private static volatile boolean allocThrows;
  private static volatile int lastError;
  private static volatile boolean lastErrorThrows;
  private static volatile long seenAddress;
  private static volatile long seenBytes;
  private static volatile long seenType;
  private static volatile long seenProtection;
  private static volatile int allocCalls;

  static MemorySegment fakeVirtualAlloc(final MemorySegment address, final long bytes, final long type,
      final long protection) {
    allocCalls++;
    seenAddress = address.address();
    seenBytes = bytes;
    seenType = type;
    seenProtection = protection;
    if (allocThrows) {
      throw new IllegalStateException("injected VirtualAlloc failure");
    }
    return allocSucceeds
        ? address
        : MemorySegment.NULL;
  }

  static int fakeGetLastError() {
    if (lastErrorThrows) {
      throw new IllegalStateException("injected GetLastError failure");
    }
    return lastError;
  }

  private static MethodHandle handle(final String name, final MethodType type) throws ReflectiveOperationException {
    return MethodHandles.lookup().findStatic(WindowsVirtualMemoryTest.class, name, type);
  }

  private static MethodHandle virtualAlloc() throws ReflectiveOperationException {
    return handle("fakeVirtualAlloc",
        MethodType.methodType(MemorySegment.class, MemorySegment.class, long.class, long.class, long.class));
  }

  private static MethodHandle getLastError() throws ReflectiveOperationException {
    return handle("fakeGetLastError", MethodType.methodType(int.class));
  }

  /** Release {@code run} through {@code vm}, which must refuse it, and return the code it records. */
  private static long failureCode(final WindowsVirtualMemory vm, final MemorySegment run) {
    assertFalse(vm.releaseRun(run), "the release is refused");
    return vm.lastErrorCode();
  }

  @AfterEach
  void reset() {
    allocSucceeds = false;
    allocThrows = false;
    lastErrorThrows = false;
    lastError = 0;
    allocCalls = 0;
  }

  @Test
  @DisplayName("MEM-106: a release resets exactly the run with MEM_RESET and a valid protection, and reports success")
  void releaseResetsTheRun() throws ReflectiveOperationException {
    final VirtualMemory vm = new WindowsVirtualMemory(virtualAlloc(), getLastError(), 4096L);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment run = arena.allocate(64 * 1024L, 4096L);
      allocSucceeds = true;

      assertTrue(vm.releaseRun(run));

      assertEquals(1, allocCalls);
      assertEquals(run.address(), seenAddress, "the run's own address");
      assertEquals(run.byteSize(), seenBytes, "the run's own length");
      assertEquals(MEM_RESET, seenType, "MEM_RESET, never MEM_DECOMMIT (MEM-104: the pages stay accessible)");
      assertTrue((seenType & MEM_DECOMMIT) == 0L);
      assertEquals(0x04L, seenProtection, "flProtect is ignored for MEM_RESET but must be valid");
    }
  }

  @Test
  @DisplayName("MEM-107/402: a refused release is reported and records the GetLastError code")
  void aRefusedReleaseReportsTheLastError() throws ReflectiveOperationException {
    final VirtualMemory vm = new WindowsVirtualMemory(virtualAlloc(), getLastError(), 4096L);
    try (Arena arena = Arena.ofConfined()) {
      lastError = 87;
      assertFalse(vm.releaseRun(arena.allocate(4096L, 4096L)));
      assertEquals(87L, ((VirtualMemory.ErrorCodes) vm).lastErrorCode());
    }
  }

  @Test
  @DisplayName("MEM-107/402: a refused release without an error code records 1")
  void aRefusedReleaseWithoutACodeReportsMinusOne() throws ReflectiveOperationException {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment run = arena.allocate(4096L, 4096L);
      lastError = 0;
      assertEquals(1L, failureCode(new WindowsVirtualMemory(virtualAlloc(), getLastError(), 4096L), run));
      assertEquals(1L, failureCode(new WindowsVirtualMemory(virtualAlloc(), null, 4096L), run),
          "no GetLastError binding: the code is unknown");
      lastErrorThrows = true;
      assertEquals(1L, failureCode(new WindowsVirtualMemory(virtualAlloc(), getLastError(), 4096L), run),
          "a failing GetLastError: the code is unknown");
    }
  }

  @Test
  @DisplayName("MEM-107: a throwing or unavailable release call is reported as a failure and never throws")
  void aThrowingOrMissingReleaseCallReportsMinusOne() throws ReflectiveOperationException {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment run = arena.allocate(4096L, 4096L);
      allocThrows = true;
      assertEquals(1L, failureCode(new WindowsVirtualMemory(virtualAlloc(), getLastError(), 4096L), run));
      assertEquals(1L, failureCode(new WindowsVirtualMemory(null, getLastError(), 4096L), run),
          "off Windows nothing is bound");
    }
  }

  @Test
  @DisplayName("MEM-106: re-charge needs no OS call on Windows; the page size is the one read at initialization")
  void reChargeIsFreeAndThePageSizeIsReported() throws ReflectiveOperationException {
    final VirtualMemory vm = new WindowsVirtualMemory(virtualAlloc(), getLastError(), 65536L);
    try (Arena arena = Arena.ofConfined()) {
      assertTrue(vm.recharge(arena.allocate(4096L, 4096L)));
    }
    assertEquals(0, allocCalls, "re-charge issues no call");
    assertEquals(65536L, vm.osPageBytes());
    assertTrue(WindowsVirtualMemory.INSTANCE.osPageBytes() >= WindowsVirtualMemory.DEFAULT_PAGE_BYTES);
  }
}
