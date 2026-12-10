/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.pax.RegionTable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class KeyValueLeafPageSecondaryFrameReliefTest {
  private static FrameSlotAllocator allocator;

  @BeforeAll
  static void initializeAllocator() {
    allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    allocator.init(128L << 20);
  }

  private static KeyValueLeafPage page() {
    return new KeyValueLeafPage(1L, IndexType.DOCUMENT,
        new ResourceConfiguration.Builder("secondary-frame-relief").build(), 1, null, null);
  }

  private static ShardedPageCache<KeyValueLeafPage> cache(final KeyValueLeafPage page) {
    final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(16L << 20);
    cache.put(new PageReference().setKey(1L).revisionCacheKey(1), page);
    return cache;
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void mem103EvictionRecyclesEverySidecarChunkClass(final int classIdx) {
    final KeyValueLeafPage page = page();
    try {
      assertFalse(page.holdsFrameOfClass(classIdx));
      final byte[] image = new byte[512];
      for (int slot = 0; slot < 25; slot++) {
        final long token = page.prepareSideSlot(0, image, image.length);
        page.publishSideSlot(slot, token);
      }
      assertEquals(25, page.getSideSlotCount());
      final long released = allocator.releaseCount(classIdx);
      final ShardedPageCache<KeyValueLeafPage> cache = cache(page);
      try {
        assertFalse(cache.evictOneFrameOfClass(3));
        assertFalse(page.isClosed());
        assertEquals(released, allocator.releaseCount(classIdx));
        assertTrue(cache.evictOneFrameOfClass(classIdx));
        assertTrue(page.isClosed());
        assertEquals(0L, cache.size());
        assertTrue(allocator.releaseCount(classIdx) > released);
        assertFalse(page.holdsFrameOfClass(classIdx));
      } finally {
        cache.close();
      }
    } finally {
      page.close();
    }
  }

  @ParameterizedTest
  @CsvSource({"1,0", "4096,1", "8192,2", "16384,3", "32768,4", "65536,5", "131072,6"})
  void mem103EvictionRecyclesColumnAllocationsIncludingDecoderSlack(final int bytes, final int classIdx) {
    final KeyValueLeafPage page = page();
    final RegionTable table = new RegionTable();
    page.setRegionTable(table);
    try {
      table.set(RegionTable.KIND_NUMBER, new byte[bytes]);
      assertEquals(bytes, table.payload(RegionTable.KIND_NUMBER).byteSize());
      final long released = allocator.releaseCount(classIdx);
      final ShardedPageCache<KeyValueLeafPage> cache = cache(page);
      try {
        assertTrue(cache.evictOneFrameOfClass(classIdx));
        assertTrue(page.isClosed());
        assertTrue(allocator.releaseCount(classIdx) > released);
        assertFalse(page.holdsFrameOfClass(classIdx));
      } finally {
        cache.close();
      }
    } finally {
      page.close();
    }
  }

  @Test
  void mem103SharedColumnsQualifyOnlyAfterTheOtherOwnerLeaves() {
    final KeyValueLeafPage page = page();
    final RegionTable table = new RegionTable();
    page.setRegionTable(table);
    table.set(RegionTable.KIND_NUMBER, new byte[1]);
    assertTrue(table.tryRetain());
    boolean borrowed = true;
    final ShardedPageCache<KeyValueLeafPage> cache = cache(page);
    try {
      final long released = allocator.releaseCount(0);
      assertFalse(cache.evictOneFrameOfClass(0));
      assertFalse(page.isClosed());
      assertEquals(1L, cache.size());
      assertEquals(released, allocator.releaseCount(0));
      table.close();
      borrowed = false;
      assertTrue(cache.evictOneFrameOfClass(0));
      assertTrue(page.isClosed());
      assertEquals(released + 1L, allocator.releaseCount(0));
    } finally {
      if (borrowed) {
        table.close();
      }
      cache.close();
      page.close();
    }
  }

  @Test
  void mem103ReplacedAndClearedColumnPayloadsStillReleaseTheirFrames() {
    final KeyValueLeafPage page = page();
    final RegionTable table = new RegionTable();
    page.setRegionTable(table);
    try {
      table.set(RegionTable.KIND_NUMBER, new byte[1]);
      table.set(RegionTable.KIND_NUMBER, new byte[4096]);
      table.set(RegionTable.KIND_NUMBER, null);
      assertTrue(table.isEmpty());
      final long smallReleased = allocator.releaseCount(0);
      final long largeReleased = allocator.releaseCount(1);
      final ShardedPageCache<KeyValueLeafPage> cache = cache(page);
      try {
        assertTrue(cache.evictOneFrameOfClass(0));
        assertTrue(page.isClosed());
        assertEquals(smallReleased + 1L, allocator.releaseCount(0));
        assertEquals(largeReleased + 1L, allocator.releaseCount(1));
      } finally {
        cache.close();
      }
    } finally {
      page.close();
    }
  }

  @Test
  void mem103ClassificationDoesNotMaterializeDeferredColumns() {
    final BytesOut<MemorySegment> wire = Bytes.elasticHeapByteBuffer();
    wire.writeInt(1);
    wire.writeByte(RegionTable.KIND_STRING);
    wire.writeByte((byte) 0);
    wire.writeInt(4096);
    wire.write(new byte[4096]);
    final int mask = RegionTable.maskOf(RegionTable.KIND_STRING);
    final KeyValueLeafPage page = page();
    page.setRegionTable(RegionTable.read(Bytes.wrapForRead(wire.bytesForRead().toByteArray()), mask, mask));
    final ShardedPageCache<KeyValueLeafPage> cache = cache(page);
    try {
      final long allocations = allocator.allocateCount(1);
      assertFalse(cache.evictOneFrameOfClass(1));
      assertEquals(allocations, allocator.allocateCount(1));
      assertNotNull(page.regionPayload(RegionTable.KIND_STRING));
      assertEquals(allocations + 1L, allocator.allocateCount(1));
      assertTrue(cache.evictOneFrameOfClass(1));
      assertTrue(page.isClosed());
    } finally {
      cache.close();
      page.close();
    }
  }

  @Test
  void mem103ExternalAndWriterArenaPayloadsDoNotRelieveSlots() {
    try (Arena arena = Arena.ofConfined()) {
      for (final boolean writer : new boolean[] {false, true}) {
        final KeyValueLeafPage page = page();
        final RegionTable table = writer
            ? RegionTable.newConfinedWriterTable()
            : new RegionTable();
        page.setRegionTable(table);
        try {
          if (writer) {
            table.set(RegionTable.KIND_NUMBER, new byte[4096]);
          } else {
            table.setSegment(RegionTable.KIND_NUMBER, arena.allocate(4096L));
          }
          final ShardedPageCache<KeyValueLeafPage> cache = cache(page);
          try {
            assertFalse(cache.evictOneFrameOfClass(0));
            assertFalse(cache.evictOneFrameOfClass(1));
            assertFalse(page.isClosed());
          } finally {
            cache.close();
          }
        } finally {
          page.close();
        }
      }
    }
  }
}
