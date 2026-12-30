/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.MemorySegmentAllocator;

import java.lang.foreign.MemorySegment;

/**
 * The page memory of row pages. A page is read, and given back, by any thread (FMT-272). The allocator confines what
 * is larger than its largest page frame to the thread that asked, so such a page gets a slab instead.
 */
public final class RowFrames {

  private static final long LARGEST_FRAME = FrameSlotAllocator.SIZE_CLASSES[FrameSlotAllocator.SIZE_CLASSES.length - 1];
  /** Only a base for {@link #toRead}; nobody reads through it. */
  private static final MemorySegment ADDRESSES = MemorySegment.NULL.reinterpret(Long.MAX_VALUE);

  private RowFrames() {}

  /**
   * Allocate memory that every thread can use, until {@link #release}.
   *
   * @throws OutOfMemoryError if the budget of the allocator has no room, even after the caches made some
   */
  public static MemorySegment allocate(final long bytes) {
    return allocate(Allocators.getInstance(), bytes);
  }

  static MemorySegment allocate(final MemorySegmentAllocator allocator, final long bytes) {
    if (bytes <= LARGEST_FRAME) {
      return allocator.allocate(bytes);
    }
    MemorySegment slab = allocator.allocateSlab(bytes);
    if (slab == null) {
      // A slab never makes the caches give pages back, but an allocation does.
      allocator.release(allocator.allocate(bytes));
      slab = allocator.allocateSlab(bytes);
      if (slab == null) {
        throw new OutOfMemoryError("No room for a row page of " + bytes + " bytes");
      }
    }
    return slab;
  }

  /** Give memory of {@link #allocate} back, from any thread. */
  public static void release(final MemorySegment frame) {
    release(Allocators.getInstance(), frame);
  }

  static void release(final MemorySegmentAllocator allocator, final MemorySegment frame) {
    if (frame.byteSize() <= LARGEST_FRAME) {
      allocator.release(frame);
    } else {
      allocator.releaseSlab(frame);
    }
  }

  /**
   * The same bytes for who reads them, with the same bounds. Each frame has a scope of its own, which says whose it is
   * when it is given back and is never closed. A read of the frame asks that scope each time, so a reader that goes from page
   * to page would load it from memory each time. This view has the scope that all slabs share.
   */
  static MemorySegment toRead(final MemorySegment frame) {
    return frame.byteSize() <= LARGEST_FRAME
        ? ADDRESSES.asSlice(frame.address(), frame.byteSize())
        : frame;
  }
}
