/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.utils.OS;

import java.lang.foreign.MemorySegment;

/**
 * The platform-specific virtual-memory plumbing behind {@link FrameSlotAllocator} — everything else
 * in the allocator (size classes, fixed-position slots, optimistic version counters, the free-slot
 * stacks) is portable Java. Reservations, first commitments, cross-class transfers, returned-slot
 * recharge, scratch reclamation and shutdown are cold paths. Warm recycled-frame and scratch-buffer
 * reuse never enters this interface.
 *
 * <p>
 * Semantics the allocator relies on:
 *
 * <ul>
 * <li>{@link #reserve} returns a region of stable virtual addresses with no physical memory
 * committed up front (POSIX: {@code mmap(MAP_NORESERVE)}; Windows:
 * {@code VirtualAlloc(MEM_RESERVE)}).</li>
 * <li>{@link #commitFresh} makes a slot writable before its FIRST use. POSIX overcommits, so
 * first-touch faults are served from the zero page and this is a no-op; Windows has no overcommit —
 * reserved pages must be committed explicitly or the first touch faults.</li>
 * <li>Once committed, a slot STAYS committed across recycle cycles — nothing here decommits, so
 * recycled slots are always touch-safe on every platform.</li>
 * <li>{@link #releaseRun} gives the physical memory of whole OS pages back without unmapping or
 * decommitting them (MEM-106): the address range stays readable and writable, and a read returns
 * zeros or the old contents. The allocator calls it only on the refusal path of a reservation
 * (MEM-103), never on recycled-slot reuse, owner release or an optimistic read.</li>
 * </ul>
 */
public interface VirtualMemory {

  /** Reserve {@code bytes} of stable virtual address space without committing physical memory. */
  MemorySegment reserve(long bytes);

  /**
   * Make a freshly handed-out slot writable.
   *
   * @return {@code true} when this call performed a native commit operation
   */
  boolean commitFresh(MemorySegment slot);

  /**
   * Release a whole region reserved by {@link #reserve}. Frame regions stay reserved until shutdown;
   * idle scratch and slab regions may be reclaimed earlier.
   *
   * @return {@code true} when this call performed a successful native release
   */
  boolean release(MemorySegment region);

  /**
   * Pre-fault {@code segment}'s pages writable in one call (Linux {@code MADV_POPULATE_WRITE}), for a
   * consumer that writes the whole segment anyway, such as a slab of decoded lanes: one call instead
   * of one fault per 4 KiB page (2.4 us each measured, half the cost of a lane fill's first touch).
   *
   * @return {@code true} when the pages were populated; {@code false} when the platform or kernel has
   *         no such call and the pages fault lazily on first touch
   * @throws OutOfMemoryError when the kernel reports it cannot back the pages ({@code ENOMEM})
   */
  default boolean populate(final MemorySegment segment) {
    return false;
  }

  /**
   * The OS page size in bytes, read from the platform (never assumed: macOS arm64 uses 16 KiB, some
   * Linux arm64 kernels 64 KiB). A run passed to {@link #releaseRun} starts and ends on a multiple of
   * it; {@link #recharge} receives an individual returned slot.
   */
  long osPageBytes();

  /**
   * Release run: give the physical memory of {@code run} back to the OS while keeping its addresses
   * reserved, committed, readable and writable (MEM-104, MEM-106): Linux
   * {@code madvise(MADV_DONTNEED)}, macOS {@code madvise(MADV_FREE_REUSABLE)}, Windows
   * {@code VirtualAlloc(MEM_RESET)}. Never {@code munmap}, {@code MEM_DECOMMIT} or
   * {@code OfferVirtualMemory}: a stale optimistic reader may still touch the run.
   *
   * @param run whole OS pages inside one reserved region, page-aligned at both ends
   * @return whether the OS accepted the call; a failure leaves the run's contents and accounting
   *         alone
   */
  boolean releaseRun(MemorySegment run);

  /**
   * Re-charge advice: {@code run}, released by {@link #releaseRun}, is about to be handed out again.
   * macOS issues {@code MADV_FREE_REUSE}, which re-enters the pages into the process footprint; Linux
   * and Windows need nothing and succeed without an OS call (MEM-106).
   *
   * @return whether the advice was accepted
   */
  boolean recharge(MemorySegment run);

  /**
   * A backend that remembers the OS error code of its last failed {@link #releaseRun} or
   * {@link #recharge} (MEM-402). Kept apart from {@link VirtualMemory}: the code is diagnostics, not
   * part of the release contract.
   */
  interface ErrorCodes {
    /** The OS error code of the last failed call, or {@code 0} when none has failed. */
    long lastErrorCode();
  }

  /** The backend for the OS this JVM runs on. */
  static VirtualMemory forCurrentPlatform() {
    return OS.isWindows()
        ? WindowsVirtualMemory.INSTANCE
        : PosixVirtualMemory.INSTANCE;
  }
}
