/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-272, rule 3: where a row page gets its memory from, and what happens when there is no room. */
@Verifies("FMT-272")
final class RowFramesConformanceTest {

  private static final int LARGEST_FRAME =
      Math.toIntExact(FrameSlotAllocator.SIZE_CLASSES[FrameSlotAllocator.SIZE_CLASSES.length - 1]);

  /** Refuses slabs until the caches gave pages back, which an allocation makes them do. */
  private static final class FullAllocator implements MemorySegmentAllocator {

    private final List<MemorySegment> frames = new ArrayList<>();
    private final boolean cachesHavePages;
    private boolean hasRoom;
    private int slabs;

    private FullAllocator(final boolean cachesHavePages) {
      this.cachesHavePages = cachesHavePages;
    }

    @Override
    public void init(final long maxBufferSize) {}

    @Override
    public boolean isInitialized() {
      return true;
    }

    @Override
    public void free() {}

    @Override
    public MemorySegment allocate(final long size) {
      hasRoom = cachesHavePages;
      final MemorySegment frame = Arena.ofAuto().allocate(size);
      frames.add(frame);
      return frame;
    }

    @Override
    public void release(final MemorySegment segment) {
      assertTrue(frames.remove(segment), "it was not allocated");
    }

    @Override
    public boolean releaseSlab(final MemorySegment slab) {
      slabs--;
      return true;
    }

    @Override
    public long getMaxBufferSize() {
      return Long.MAX_VALUE;
    }

    @Override
    public @Nullable MemorySegment allocateSlab(final long bytes) {
      if (!hasRoom) {
        return null;
      }
      slabs++;
      return Arena.global().allocate(bytes);
    }
  }

  @Test
  void aPageUpToTheLargestFrameIsAFrame() {
    final FullAllocator allocator = new FullAllocator(true);
    final MemorySegment frame = RowFrames.allocate(allocator, LARGEST_FRAME);
    assertSame(allocator.frames.getFirst(), frame);
    assertEquals(0, allocator.slabs);
    RowFrames.release(allocator, frame);
    assertTrue(allocator.frames.isEmpty(), "the frame was not given back");
    assertEquals(0, allocator.slabs);
  }

  @Test
  void aLargerPageMakesTheCachesGivePagesBack() {
    final FullAllocator allocator = new FullAllocator(true);
    final MemorySegment slab = RowFrames.allocate(allocator, LARGEST_FRAME + 1L);
    assertEquals((long) LARGEST_FRAME + 1, slab.byteSize());
    assertEquals(1, allocator.slabs);
    assertTrue(allocator.frames.isEmpty(), "memory of one thread is left");
    RowFrames.release(allocator, slab);
    assertEquals(0, allocator.slabs);
  }

  @Test
  void withoutRoomTheReadFailsAndNothingIsLeft() {
    final FullAllocator allocator = new FullAllocator(false);
    assertThrows(OutOfMemoryError.class, () -> RowFrames.allocate(allocator, LARGEST_FRAME + 1L));
    assertTrue(allocator.frames.isEmpty(), "memory is left");
  }

  /** Each frame has a scope of its own, and who goes from page to page would load it each time. */
  @Test
  void theViewsOfAllFramesHaveOneScope() {
    try (final Arena one = Arena.ofShared(); final Arena other = Arena.ofShared()) {
      final MemorySegment.Scope scope = RowFrames.toRead(one.allocate(4_096)).scope();
      assertEquals(scope, RowFrames.toRead(other.allocate(4_096)).scope());
      assertEquals(scope, RowFrames.toRead(other.allocate(LARGEST_FRAME)).scope());
      final MemorySegment slab = other.allocate(LARGEST_FRAME + 1L);
      assertSame(slab, RowFrames.toRead(slab)); // slabs have one already
    }
  }

  /** A reader has the bounds of the frame, and not those of the memory around it. */
  @Test
  void theViewOfAFrameHasItsBounds() {
    final MemorySegment frame = Arena.global().allocate(4_096);
    final MemorySegment view = RowFrames.toRead(frame);
    assertEquals(frame.address(), view.address());
    assertEquals(4_096, view.byteSize());
    assertThrows(IndexOutOfBoundsException.class, () -> view.get(ValueLayout.JAVA_BYTE, 4_096));
  }
}
