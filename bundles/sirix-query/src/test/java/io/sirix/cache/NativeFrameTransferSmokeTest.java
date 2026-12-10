/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-103 (a) in the native image (spec/MEM-memory-pool.md, step 1): the 64 KiB class fills the
 * frame limit, every frame is released, and a 4 KiB frame is then served by returning recycled 64
 * KiB frames to the OS instead of failing after the allocator's 10 s wait. It runs the platform
 * release primitive and the OS page-size query through the image's registered downcalls.
 */
@Tag("native-image")
final class NativeFrameTransferSmokeTest {

  private static final long MIB = 1024L * 1024L;
  private static final long BUDGET = 32L * MIB;
  private static final long FRAME_LIMIT = BUDGET - BUDGET / 8;
  private static final long LARGE_FRAME = 64L * 1024L;

  @Test
  void aSmallFrameIsServedFromTheBudgetOfReleasedLargeFrames() {
    final FrameSlotAllocator allocator = new FrameSlotAllocator(BUDGET);
    try {
      final List<FrameSlotAllocator.FrameSlot> frames = new ArrayList<>();
      FrameSlotAllocator.FrameSlot slot;
      while ((slot = allocator.allocateSlot(LARGE_FRAME)) != null) {
        slot.segment().set(ValueLayout.JAVA_LONG, 0L, 42L);
        frames.add(slot);
      }
      assertEquals(FRAME_LIMIT, frames.size() * LARGE_FRAME, "the 64 KiB class fills the frame limit");
      for (final FrameSlotAllocator.FrameSlot frame : frames) {
        frame.close();
      }

      final MemorySegment small = allocator.allocate(4096L);

      assertNotNull(small);
      assertTrue(allocator.getPhysicalMemoryBytes() < FRAME_LIMIT,
          "recycled 64 KiB frames were returned and refunded: " + allocator.getPhysicalMemoryBytes());
      allocator.release(small);
    } finally {
      allocator.shutdown();
    }
  }
}
