/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.FrameSlotAllocator.FrameSlot;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class FrameSlotAllocatorSearchProgressTest {
  private static final long KIB = 1024L;
  private static final long MIB = 1024L * KIB;

  @Test
  void mem103And105DrainAndRefillHaveLinearSearchWork() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final List<FrameSlot> frames = fixture.fill(0);
      fixture.releaseAll(frames);
      final long before = fixture.allocator.frameSearchWordCount(0);
      final int batches = frames.size() / 512;
      for (int batch = 0; batch < batches; batch++) {
        assertTrue(fixture.reserveNonFrame(2 * MIB));
      }
      assertEquals(frames.size(), MemPoolSeam.returned(fixture.allocator, 0));
      final long drainWork = fixture.allocator.frameSearchWordCount(0) - before;
      assertTrue(drainWork >= frames.size(), "the dense drain visits every slot's word");
      assertTrue(drainWork <= frames.size() + (frames.size() + 63L) / 64L,
          "MEM-103: successive batches must not rescan cleared prefixes");
      fixture.refundNonFrame((long) batches * 2 * MIB);
      final long refillBefore = fixture.allocator.frameSearchWordCount(0);
      for (int i = 0; i < frames.size(); i++) {
        assertNotNull(fixture.allocate(0));
      }
      final long refillWork = fixture.allocator.frameSearchWordCount(0) - refillBefore;
      assertTrue(refillWork >= frames.size(), "each returned claim inspects a word");
      assertTrue(refillWork <= 2L * frames.size(),
          "MEM-105: refill must not rescan cleared prefixes");
      assertEquals(frames.size(), MemPoolSeam.minted(fixture.allocator, 0));
      fixture.assertAccounting("drained and refilled");
    }
  }

  @Test
  void mem103And105FindNewBitsBehindTheirSearchPosition() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final List<FrameSlot> frames = fixture.fill(0);
      fixture.releaseAll(frames.subList(512, 1024));
      assertTrue(fixture.reserveNonFrame(2 * MIB));
      fixture.refundNonFrame(2 * MIB);
      for (int i = 0; i < 512; i++) {
        assertNotNull(fixture.allocate(0));
      }
      fixture.releaseAll(frames.subList(0, 512));
      assertTrue(fixture.reserveNonFrame(2 * MIB), "a transfer must wrap to earlier recycled slots");
      fixture.refundNonFrame(2 * MIB);
      for (int i = 0; i < 512; i++) {
        final FrameSlot slot = fixture.allocate(0);
        assertNotNull(slot, "a returned-slot search must wrap to earlier returned slots");
        assertTrue(slot.slotIndex() < 512);
      }
      assertEquals(frames.size(), MemPoolSeam.minted(fixture.allocator, 0));
      assertEquals(0, MemPoolSeam.returned(fixture.allocator, 0));
      fixture.assertAccounting("both searches wrapped");
    }
  }
}
