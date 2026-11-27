/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.utils.OS;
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
 * charge stays at its peak. {@code MEM_DECOMMIT} and {@code OfferVirtualMemory} are never used: both
 * make the pages fault on access, and a stale optimistic reader may still touch them.</li>
 * </ul>
 *
 * <p>
 * Bindings are attempted only on Windows, so class-loading is side-effect free elsewhere.
 */
final class WindowsVirtualMemory implements VirtualMemory {

  static final WindowsVirtualMemory INSTANCE = new WindowsVirtualMemory();

  private static final Logger LOGGER = LoggerFactory.getLogger(WindowsVirtualMemory.class);

  private static final long MEM_COMMIT = 0x1000;
  private static final long MEM_RESERVE = 0x2000;
  private static final long MEM_RELEASE = 0x8000;
  private static final long MEM_RESET = 0x80000;
  private static final long PAGE_READWRITE = 0x04;

  private static final MethodHandle VIRTUAL_ALLOC;
  private static final MethodHandle VIRTUAL_FREE;
  private static final MethodHandle GET_LAST_ERROR;

  /** {@code dwPageSize} of {@code SYSTEM_INFO}, read once at class initialization. */
  private static final long PAGE_BYTES;

  /** Byte offset of {@code dwPageSize} in {@code SYSTEM_INFO} (after two {@code WORD}s). */
  private static final long SYSTEM_INFO_PAGE_SIZE_OFFSET = 4L;

  /** {@code sizeof(SYSTEM_INFO)} on 64-bit Windows, rounded up. */
  private static final long SYSTEM_INFO_BYTES = 64L;

  static {
    MethodHandle alloc = null;
    MethodHandle free = null;
    MethodHandle lastError = null;
    long pageBytes = 4096L;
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
      lastError = kernel32.find("GetLastError")
                          .map(symbol -> linker.downcallHandle(symbol, FunctionDescriptor.of(ValueLayout.JAVA_INT)))
                          .orElse(null);
      pageBytes = readPageBytes(linker, kernel32);
    }
    VIRTUAL_ALLOC = alloc;
    VIRTUAL_FREE = free;
    GET_LAST_ERROR = lastError;
    PAGE_BYTES = pageBytes;
  }

  /** {@code GetSystemInfo().dwPageSize}; the documented 4 KiB when the call is unavailable. */
  private static long readPageBytes(final Linker linker, final SymbolLookup kernel32) {
    final MethodHandle systemInfo = kernel32.find("GetSystemInfo")
                                            .map(symbol -> linker.downcallHandle(symbol,
                                                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS)))
                                            .orElse(null);
    if (systemInfo == null) {
      return 4096L;
    }
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment info = arena.allocate(SYSTEM_INFO_BYTES);
      systemInfo.invokeExact(info);
      final long pageBytes = Integer.toUnsignedLong(info.get(ValueLayout.JAVA_INT, SYSTEM_INFO_PAGE_SIZE_OFFSET));
      return pageBytes >= 4096L && Long.bitCount(pageBytes) == 1
          ? pageBytes
          : 4096L;
    } catch (final Throwable t) {
      LOGGER.warn("GetSystemInfo failed ({}); assuming 4 KiB pages", t.getMessage());
      return 4096L;
    }
  }

  private WindowsVirtualMemory() {}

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
    return PAGE_BYTES;
  }

  @Override
  public int discard(final MemorySegment run) {
    if (VIRTUAL_ALLOC == null) {
      return -1;
    }
    try {
      // flProtect is ignored for MEM_RESET but must be a valid protection value.
      final MemorySegment addr =
          (MemorySegment) VIRTUAL_ALLOC.invokeExact(run, run.byteSize(), MEM_RESET, PAGE_READWRITE);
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
  public int reuse(final MemorySegment run) {
    return 0;
  }

  @Override
  public boolean requiresReuseAdvice() {
    return false;
  }

  private static int lastErrorOrUnknown() {
    if (GET_LAST_ERROR == null) {
      return -1;
    }
    try {
      final int code = (int) GET_LAST_ERROR.invokeExact();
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
