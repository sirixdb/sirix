/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.page;

import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class HOTLeafPageFrameClassTest {
  private static FrameSlotAllocator allocator;

  @BeforeAll
  static void initializeAllocator() {
    allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    allocator.init(8L * 1024 * 1024 * 1024);
  }

  @Test
  void mem103UnbackedImagesCannotRelieveAFrameSlot() {
    try (Arena arena = Arena.ofConfined()) {
      final HOTLeafPage leaf =
          new HOTLeafPage(2L, 1, IndexType.PATH, arena.allocate(8192L), null, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
      try {
        for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
          assertFalse(leaf.holdsFrameOfClass(classIdx));
        }
      } finally {
        leaf.close();
      }
    }
  }

  @Test
  void mem103NewLeavesClassifyTheirOwnedFrame() {
    final HOTLeafPage leaf = new HOTLeafPage(3L, 1, IndexType.PATH);
    try {
      assertTrue(leaf.holdsFrameOfClass(FrameSlotAllocator.indexForSize(HOTLeafPage.DEFAULT_SIZE)));
    } finally {
      leaf.close();
    }
  }

  @Test
  void mem103SlotReliefEvictsTheBackingFramesClass() {
    final MemorySegment backing = allocator.allocate(8192L);
    final HOTLeafPage leaf = new HOTLeafPage(4L, 1, IndexType.PATH, backing.asSlice(64L, 4096L),
        () -> allocator.release(backing), new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
    leaf.setStampBaseSegment(backing);
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(16L << 20);
    try {
      cache.put(new PageReference().setKey(4L).revisionCacheKey(1), leaf);
      final long released = allocator.releaseCount(1);
      assertFalse(cache.evictOneFrameOfClass(0));
      assertFalse(leaf.isClosed());
      assertTrue(cache.evictOneFrameOfClass(1));
      assertTrue(leaf.isClosed());
      assertEquals(released + 1L, allocator.releaseCount(1));
    } finally {
      cache.close();
      leaf.close();
    }
  }

  @Test
  void mem103SlotReliefClassifiesTheBackingFrameAcrossPromotionAndClose() {
    final MemorySegment backing = allocator.allocate(8192L);
    final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.PATH, backing.asSlice(64L, 4096L),
        () -> allocator.release(backing), new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
    leaf.setStampBaseSegment(backing);
    try {
      assertEquals(4096L, leaf.slotCapacity());
      assertEquals(8192L, leaf.getActualMemorySize());
      assertTrue(leaf.holdsFrameOfClass(1), "the serialized header and payload retain an 8 KiB frame");
      assertFalse(leaf.holdsFrameOfClass(0));
      assertFalse(leaf.holdsFrameOfClass(-1));
      assertTrue(leaf.put(new byte[] {1}, new byte[] {2}));
      final int promotedClass = FrameSlotAllocator.indexForSize(HOTLeafPage.DEFAULT_SIZE);
      assertTrue(leaf.holdsFrameOfClass(promotedClass));
      assertFalse(leaf.holdsFrameOfClass(1));
    } finally {
      leaf.close();
    }
    for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
      assertFalse(leaf.holdsFrameOfClass(classIdx));
    }
  }
}
