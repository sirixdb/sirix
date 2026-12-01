/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.FrameSlotAllocator.FrameSlot;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
      // One probe per returned frame, plus at most two boundary probes per minted word.
      assertTrue(refillWork <= frames.size() + 2L * ((frames.size() + 63L) / 64L),
          "MEM-105: refill must not rescan cleared prefixes");
      assertEquals(frames.size(), MemPoolSeam.minted(fixture.allocator, 0));
      fixture.assertAccounting("drained and refilled");
    }
  }

  @Test
  void mem103SparseTransfersWrapAtThePartiallyMintedFinalWord() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final List<FrameSlot> frames = fixture.allocate(0, 578);
      assertTrue(fixture.reserveNonFrame(fixture.frameLimit() - 578L * 4096L));
      fixture.releaseAll(frames.subList(3, 515));
      fixture.release(frames.get(576));

      assertTrue(fixture.reserveNonFrame(2 * MIB));
      assertEquals(512L, MemPoolSeam.returned(fixture.allocator, 0));
      // The next free slot is at the start of the word after an empty word's suffix.
      assertTrue(fixture.reserveNonFrame(1L));
      assertEquals(513L, MemPoolSeam.returned(fixture.allocator, 0));

      fixture.release(frames.getFirst());
      // Only slot 0 can cover this shortfall: search must cross the partial final word.
      assertTrue(fixture.reserveNonFrame(4096L));
      assertEquals(514L, MemPoolSeam.returned(fixture.allocator, 0));
      fixture.assertAccounting("sparse transfer wrapped across a partial final word");
    }
  }

  @Test
  void mem104AnUnmintedGranuleTailDoesNotAddSearchWork() {
    try (MemPoolFixture fixture = MemPoolFixture.create(16 * KIB)) {
      final List<FrameSlot> frames = fixture.allocate(0, 7);
      assertTrue(fixture.reserveNonFrame(fixture.frameLimit() - 7L * 4096L));
      fixture.releaseAll(frames);
      final long before = fixture.allocator.frameSearchWordCount(0);

      assertFalse(fixture.reserveNonFrame(16 * KIB + 1L), "only one whole OS page can be returned");
      assertEquals(4L, MemPoolSeam.returned(fixture.allocator, 0));
      assertEquals(3L, fixture.allocator.recycledSlotCount(0));
      // One complete 16 KiB granule, inspected once before and once after its refund.
      assertTrue(fixture.allocator.frameSearchWordCount(0) - before <= 2L,
          "MEM-104: an unminted granule tail cannot contribute candidate probes");
      fixture.assertAccounting("the incomplete OS page stays charged");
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
