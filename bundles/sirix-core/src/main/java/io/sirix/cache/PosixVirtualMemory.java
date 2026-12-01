/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.utils.OS;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;

/**
 * {@link VirtualMemory} over POSIX {@code mmap}/{@code madvise}/{@code munmap}. Linux and macOS
 * differ only in mmap FLAG VALUES ({@code MAP_ANON} is {@code 0x20} on Linux but {@code 0x1000} on
 * Darwin, and Darwin has no {@code MAP_NORESERVE}); the calls are otherwise identical.
 *
 * <p>
 * Symbols are bound SOFTLY: class-loading never throws on a platform that lacks them (Windows
 * class-loads this via {@link VirtualMemory#forCurrentPlatform} resolution paths); actually using
 * an unbound operation fails fast with an actionable message.
 */
final class PosixVirtualMemory implements VirtualMemory, VirtualMemory.ErrorCodes {

  private static final Logger LOGGER = LoggerFactory.getLogger(PosixVirtualMemory.class);

  private static final Linker LINKER = Linker.nativeLinker();
  private static final MethodHandle MMAP;
  private static final MethodHandle MUNMAP;
  private static final MethodHandle MADVISE;
  private static final @Nullable MethodHandle GETPAGESIZE;

  private static final int PROT_READ = 0x1;
  private static final int PROT_WRITE = 0x2;
  private static final int MAP_PRIVATE = 0x02;
  private static final int MAP_ANONYMOUS = OS.isMacOSX()
      ? 0x1000
      : 0x20;
  private static final int MAP_NORESERVE = OS.isMacOSX()
      ? 0
      : 0x4000;
  private static final int MADV_POPULATE_WRITE = 23;
  /** Linux: drop the pages; the next touch faults in zero-filled ones. */
  private static final int MADV_DONTNEED = 4;
  /**
   * macOS: the pages leave the footprint and the kernel may reclaim them; contents are zeros or the
   * old bytes. {@code MADV_DONTNEED} on Darwin only deactivates pages (MEM-106), so it is never used.
   */
  private static final int MADV_FREE_REUSABLE = 7;
  /** macOS: a run discarded with {@link #MADV_FREE_REUSABLE} is in use again. */
  private static final int MADV_FREE_REUSE = 8;
  /** No re-charge advice: Linux reuses a discarded page by touching it. */
  static final int NO_ADVICE = -1;
  /** The release advice of this platform (MEM-106). */
  static final int DISCARD_ADVICE = OS.isMacOSX()
      ? MADV_FREE_REUSABLE
      : MADV_DONTNEED;
  /** The re-charge advice of this platform, or {@link #NO_ADVICE}. */
  static final int REUSE_ADVICE = OS.isMacOSX()
      ? MADV_FREE_REUSE
      : NO_ADVICE;
  /**
   * Used when the page size cannot be read: every supported page size divides it, so a run aligned to
   * it is whole pages on any of them.
   */
  private static final long FALLBACK_PAGE_BYTES = 64L * 1024;
  private static final int ENOMEM = 12;
  private static final int EINVAL = 22;
  private static final @Nullable MethodHandle ERRNO_LOCATION;

  /**
   * Set once {@code MADV_POPULATE_WRITE} returned {@code EINVAL} (a kernel before 5.14): never
   * retried.
   */
  private static volatile boolean populateUnsupported;

  static {
    MMAP = bind("mmap", FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG,
        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG));
    MUNMAP = bind("munmap", FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG));
    MADVISE = bind("madvise",
        FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG, ValueLayout.JAVA_INT));
    // Thread-local errno: glibc and musl call it __errno_location, Darwin calls it __error.
    MethodHandle errnoLocation = bind("__errno_location", FunctionDescriptor.of(ValueLayout.ADDRESS));
    if (errnoLocation == null) {
      errnoLocation = bind("__error", FunctionDescriptor.of(ValueLayout.ADDRESS));
    }
    ERRNO_LOCATION = errnoLocation;
    GETPAGESIZE = bind("getpagesize", FunctionDescriptor.of(ValueLayout.JAVA_INT));
  }

  /** The OS page size, read once: it cannot change while the process runs. */
  private static final long PAGE_BYTES = readPageBytes();

  private static long readPageBytes() {
    if (GETPAGESIZE == null) {
      LOGGER.warn("getpagesize is unavailable; assuming {}-byte pages for frame release", FALLBACK_PAGE_BYTES);
      return FALLBACK_PAGE_BYTES;
    }
    try {
      final long pageBytes = (int) GETPAGESIZE.invokeExact();
      if (pageBytes >= 4096L && Long.bitCount(pageBytes) == 1) {
        return pageBytes;
      }
      LOGGER.warn("getpagesize returned {}; assuming {}-byte pages for frame release", pageBytes, FALLBACK_PAGE_BYTES);
    } catch (final Throwable t) {
      LOGGER.warn("getpagesize failed ({}); assuming {}-byte pages for frame release", t.getMessage(),
          FALLBACK_PAGE_BYTES);
    }
    return FALLBACK_PAGE_BYTES;
  }

  private static MethodHandle bind(final String symbol, final FunctionDescriptor descriptor) {
    return LINKER.defaultLookup().find(symbol).map(s -> LINKER.downcallHandle(s, descriptor)).orElse(null);
  }

  /** The platform backend over the bound libc functions and this OS's advice values. */
  static final PosixVirtualMemory INSTANCE = new PosixVirtualMemory(MADVISE, DISCARD_ADVICE, REUSE_ADVICE);

  /** {@code madvise}; {@code null} when libc has none. */
  private final @Nullable MethodHandle madvise;

  /** The release advice (MEM-106). */
  private final int discardAdvice;

  /** The re-charge advice, or {@link #NO_ADVICE}. */
  private final int reuseAdvice;

  /** The errno of the last failed advice, {@code 1} when none was readable, {@code 0} before any. */
  private volatile long lastErrorCode;

  /**
   * A backend whose release and re-charge go through {@code madvise} with the given advice values; a
   * test passes another platform's values, or a handle of the same type, to exercise those paths.
   */
  PosixVirtualMemory(final @Nullable MethodHandle madvise, final int discardAdvice, final int reuseAdvice) {
    this.madvise = madvise;
    this.discardAdvice = discardAdvice;
    this.reuseAdvice = reuseAdvice;
  }

  @Override
  public MemorySegment reserve(final long bytes) {
    if (MMAP == null) {
      throw new IllegalStateException("FrameSlotAllocator requires a POSIX libc (mmap); "
          + "on Windows the Windows virtual-memory backend is selected automatically");
    }
    try {
      final MemorySegment addr = (MemorySegment) MMAP.invokeExact(MemorySegment.NULL, bytes, PROT_READ | PROT_WRITE,
          MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0L);
      // mmap signals failure with MAP_FAILED (-1), not NULL.
      if (addr.address() == 0 || addr.address() == -1L) {
        throw new OutOfMemoryError("mmap failed for " + bytes + " bytes");
      }
      return addr.reinterpret(bytes);
    } catch (final OutOfMemoryError oom) {
      throw oom;
    } catch (final Throwable t) {
      throw new RuntimeException("Failed to mmap allocator region", t);
    }
  }

  @Override
  public boolean commitFresh(final MemorySegment slot) {
    return false;
  }

  @Override
  public boolean populate(final MemorySegment segment) {
    if (MADVISE == null || !OS.isLinux() || populateUnsupported) {
      return false;
    }
    final int rc;
    try {
      rc = (int) MADVISE.invokeExact(segment, segment.byteSize(), MADV_POPULATE_WRITE);
    } catch (final Throwable t) {
      LOGGER.debug("MADV_POPULATE_WRITE failed: {}", t.getMessage());
      return false;
    }
    if (rc == 0) {
      return true;
    }
    final int errno = errno();
    if (errno == ENOMEM) {
      throw new OutOfMemoryError("madvise(MADV_POPULATE_WRITE) could not back " + segment.byteSize()
          + " bytes of slab memory with physical pages (ENOMEM)");
    }
    if (errno == EINVAL) {
      markPopulateUnsupported();
    }
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug("MADV_POPULATE_WRITE rc={} errno={} on address 0x{} ({} bytes)", rc, errno,
          Long.toHexString(segment.address()), segment.byteSize());
    }
    return false;
  }

  /** Latches the refusal for the whole process: the kernel lacks the advice, not this instance. */
  private static void markPopulateUnsupported() {
    populateUnsupported = true;
  }

  /** The calling thread's {@code errno}, or {@code -1} when the platform exposes none. */
  private static int errno() {
    if (ERRNO_LOCATION == null) {
      return -1;
    }
    try {
      final MemorySegment location = (MemorySegment) ERRNO_LOCATION.invokeExact();
      return location.reinterpret(Integer.BYTES).get(ValueLayout.JAVA_INT, 0L);
    } catch (final Throwable _) {
      return -1;
    }
  }

  @Override
  public long osPageBytes() {
    return PAGE_BYTES;
  }

  @Override
  public boolean releaseRun(final MemorySegment run) {
    return succeeded(advise(madvise, run, discardAdvice));
  }

  @Override
  public boolean recharge(final MemorySegment run) {
    return reuseAdvice == NO_ADVICE || succeeded(advise(madvise, run, reuseAdvice));
  }

  @Override
  public long lastErrorCode() {
    return lastErrorCode;
  }

  /** Remembers a failure's error code (MEM-402); {@code result} is {@link #advise}'s. */
  private boolean succeeded(final int result) {
    if (result == 0) {
      return true;
    }
    lastErrorCode = -result;
    return false;
  }

  /**
   * {@code madvise(run, advice)} through {@code madvise}, the bound libc function (a parameter so the
   * failure paths are testable): {@code 0}, or the negated {@code errno} ({@code -1} if unknown or
   * the call is unavailable or threw).
   */
  static int advise(final @Nullable MethodHandle madvise, final MemorySegment run, final int advice) {
    if (madvise == null) {
      return -1;
    }
    final int rc;
    try {
      rc = (int) madvise.invokeExact(run, run.byteSize(), advice);
    } catch (final Throwable t) {
      LOGGER.debug("madvise({}) failed: {}", advice, t.getMessage());
      return -1;
    }
    if (rc == 0) {
      return 0;
    }
    // A failure without a usable errno still reports a negative code.
    return -Math.max(errno(), 1);
  }

  @Override
  public boolean release(final MemorySegment region) {
    if (MUNMAP == null) {
      return false;
    }
    try {
      final int rc = (int) MUNMAP.invokeExact(region, region.byteSize());
      if (rc != 0) {
        LOGGER.warn("munmap returned {} for region size {}", rc, region.byteSize());
      }
      return rc == 0;
    } catch (final Throwable t) {
      LOGGER.warn("munmap failed on shutdown: {}", t.getMessage());
      return false;
    }
  }
}
