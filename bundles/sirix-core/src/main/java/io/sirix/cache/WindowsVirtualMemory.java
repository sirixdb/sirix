/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.utils.OS;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;

/**
 * {@link VirtualMemory} over kernel32 {@code VirtualAlloc}/{@code VirtualFree} — the faithful
 * Windows port of the frame-slot allocator's plumbing:
 *
 * <ul>
 * <li>{@code VirtualAlloc(MEM_RESERVE)} reserves the per-size-class region: address space only, no
 * commit charge — the analogue of {@code mmap(MAP_NORESERVE)}.</li>
 * <li>{@code VirtualAlloc(addr, size, MEM_COMMIT)} commits a fresh slot before first use. Windows
 * has NO overcommit: touching reserved-but-uncommitted pages faults, so unlike POSIX this step is
 * mandatory. Commit charge is bounded by the allocator's physical budget, never the 32
 * GiB-per-class reservation.</li>
 * <li>{@code VirtualFree(MEM_RELEASE)} drops a whole region at shutdown.</li>
 * <li>{@code VirtualAlloc(addr, size, MEM_RESET)} gives a run's RAM back on demand (decision Q2 of
 * MEM-106): the pages stay committed and accessible, a read returns zeros or the old contents, and
 * the memory manager frees the RAM when it needs it, not necessarily at the call. The OS commit
 * charge stays at its peak. {@code MEM_DECOMMIT} and {@code OfferVirtualMemory} are never used:
 * both make the pages fault on access, and a stale optimistic reader may still touch them.</li>
 * </ul>
 *
 * <p>
 * Bindings are attempted only on Windows, so class-loading is side-effect free elsewhere.
 */
final class WindowsVirtualMemory implements VirtualMemory, VirtualMemory.ErrorCodes {

  private static final Logger LOGGER = LoggerFactory.getLogger(WindowsVirtualMemory.class);

  private static final long MEM_COMMIT = 0x1000;
  private static final long MEM_RESERVE = 0x2000;
  private static final long MEM_RELEASE = 0x8000;
  private static final long MEM_RESET = 0x80000;
  private static final long PAGE_READWRITE = 0x04;

  private static final MethodHandle VIRTUAL_ALLOC;
  private static final MethodHandle VIRTUAL_FREE;

  /** The documented Windows page size, used when {@code GetSystemInfo} cannot be read. */
  static final long DEFAULT_PAGE_BYTES = 4096L;

  /** Byte offset of {@code dwPageSize} in {@code SYSTEM_INFO} (after two {@code WORD}s). */
  private static final long SYSTEM_INFO_PAGE_SIZE_OFFSET = 4L;

  /** {@code sizeof(SYSTEM_INFO)} on 64-bit Windows, rounded up. */
  private static final long SYSTEM_INFO_BYTES = 64L;

  static final WindowsVirtualMemory INSTANCE;

  static {
    MethodHandle alloc = null;
    MethodHandle free = null;
    MethodHandle lastError = null;
    long pageBytes = DEFAULT_PAGE_BYTES;
    if (OS.isWindows()) {
      // VirtualAlloc/VirtualFree live in kernel32.dll; the nativeLinker default lookup only
      // covers the C runtime.
      final Linker linker = Linker.nativeLinker();
      final SymbolLookup kernel32 = SymbolLookup.libraryLookup("kernel32.dll", Arena.global());
      alloc = linker.downcallHandle(
          kernel32.find("VirtualAlloc")
                  .orElseThrow(() -> new RuntimeException("VirtualAlloc not found in kernel32.dll")),
          FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG, ValueLayout.JAVA_LONG,
              ValueLayout.JAVA_LONG));
      free = linker.downcallHandle(
          kernel32.find("VirtualFree").orElseThrow(() -> new RuntimeException("VirtualFree not found in kernel32.dll")),
          FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG,
              ValueLayout.JAVA_LONG));
      lastError = linker.downcallHandle(kernel32.find("GetLastError").orElseThrow(),
          FunctionDescriptor.of(ValueLayout.JAVA_INT));
      pageBytes = readPageBytes(linker.downcallHandle(kernel32.find("GetSystemInfo").orElseThrow(),
          FunctionDescriptor.ofVoid(ValueLayout.ADDRESS)));
    }
    VIRTUAL_ALLOC = alloc;
    VIRTUAL_FREE = free;
    INSTANCE = new WindowsVirtualMemory(alloc, lastError, pageBytes);
  }

  /** {@code VirtualAlloc}, used here for {@code MEM_RESET}; {@code null} off Windows. */
  private final @Nullable MethodHandle resetCall;

  /** {@code GetLastError}; {@code null} off Windows. */
  private final @Nullable MethodHandle lastErrorCall;

  /** {@code dwPageSize} of {@code SYSTEM_INFO}, read once at class initialization. */
  private final long pageBytes;

  /**
   * The error code of the last failed reset, {@code 1} when none was readable, {@code 0} before any.
   */
  private volatile long lastErrorCode;

  /**
   * The backend over the given kernel32 handles; the platform instance is {@link #INSTANCE}, a test
   * passes handles of the same types to exercise the release path off Windows.
   */
  WindowsVirtualMemory(final @Nullable MethodHandle resetCall, final @Nullable MethodHandle lastErrorCall,
      final long pageBytes) {
    this.resetCall = resetCall;
    this.lastErrorCall = lastErrorCall;
    this.pageBytes = pageBytes;
  }

  /** {@code GetSystemInfo().dwPageSize}; the documented 4 KiB when the call fails. */
  private static long readPageBytes(final MethodHandle systemInfo) {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment info = arena.allocate(SYSTEM_INFO_BYTES);
      systemInfo.invokeExact(info);
      final long pageBytes = Integer.toUnsignedLong(info.get(ValueLayout.JAVA_INT, SYSTEM_INFO_PAGE_SIZE_OFFSET));
      return pageBytes >= DEFAULT_PAGE_BYTES && Long.bitCount(pageBytes) == 1
          ? pageBytes
          : DEFAULT_PAGE_BYTES;
    } catch (final Throwable t) {
      LOGGER.warn("GetSystemInfo failed ({}); assuming 4 KiB pages", t.getMessage());
      return DEFAULT_PAGE_BYTES;
    }
  }

  @Override
  public MemorySegment reserve(final long bytes) {
    if (VIRTUAL_ALLOC == null) {
      throw new IllegalStateException("WindowsVirtualMemory requires Windows (kernel32 VirtualAlloc)");
    }
    try {
      final MemorySegment addr =
          (MemorySegment) VIRTUAL_ALLOC.invokeExact(MemorySegment.NULL, bytes, MEM_RESERVE, PAGE_READWRITE);
      if (addr.address() == 0) {
        throw new OutOfMemoryError("VirtualAlloc(MEM_RESERVE) failed for " + bytes + " bytes");
      }
      return addr.reinterpret(bytes);
    } catch (final OutOfMemoryError oom) {
      throw oom;
    } catch (final Throwable t) {
      throw new RuntimeException("Failed to reserve allocator region", t);
    }
  }

  @Override
  public boolean commitFresh(final MemorySegment slot) {
    try {
      final MemorySegment addr =
          (MemorySegment) VIRTUAL_ALLOC.invokeExact(slot, slot.byteSize(), MEM_COMMIT, PAGE_READWRITE);
      if (addr.address() == 0) {
        throw new OutOfMemoryError("VirtualAlloc(MEM_COMMIT) failed for slot of " + slot.byteSize()
            + " bytes — physical memory (commit charge) exhausted");
      }
      return true;
    } catch (final OutOfMemoryError oom) {
      throw oom;
    } catch (final Throwable t) {
      throw new RuntimeException("Failed to commit slot", t);
    }
  }

  @Override
  public long osPageBytes() {
    return pageBytes;
  }

  @Override
  public boolean releaseRun(final MemorySegment run) {
    final int result = reset(run);
    if (result == 0) {
      return true;
    }
    lastErrorCode = -result;
    return false;
  }

  /**
   * {@code VirtualAlloc(run, MEM_RESET)}: {@code 0}, or the negated error code ({@code -1} if
   * unknown).
   */
  private int reset(final MemorySegment run) {
    if (resetCall == null) {
      return -1;
    }
    try {
      // flProtect is ignored for MEM_RESET but must be a valid protection value.
      final MemorySegment addr = (MemorySegment) resetCall.invokeExact(run, run.byteSize(), MEM_RESET, PAGE_READWRITE);
      if (addr.address() != 0) {
        return 0;
      }
      return lastErrorOrUnknown();
    } catch (final Throwable t) {
      LOGGER.debug("VirtualAlloc(MEM_RESET) failed: {}", t.getMessage());
      return -1;
    }
  }

  /** Windows re-charges nothing: a reset page stays committed and is reused by writing it. */
  @Override
  public boolean recharge(final MemorySegment run) {
    return true;
  }

  @Override
  public long lastErrorCode() {
    return lastErrorCode;
  }

  private int lastErrorOrUnknown() {
    if (lastErrorCall == null) {
      return -1;
    }
    try {
      final int code = (int) lastErrorCall.invokeExact();
      return code > 0
          ? -code
          : -1;
    } catch (final Throwable _) {
      return -1;
    }
  }

  @Override
  public boolean release(final MemorySegment region) {
    try {
      final int freed = (int) VIRTUAL_FREE.invokeExact(region, 0L, MEM_RELEASE);
      if (freed == 0) {
        LOGGER.warn("VirtualFree(MEM_RELEASE) failed for region size {}", region.byteSize());
      }
      return freed != 0;
    } catch (final Throwable t) {
      LOGGER.warn("VirtualFree failed on shutdown: {}", t.getMessage());
      return false;
    }
  }
}
