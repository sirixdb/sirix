/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.chunked;

import io.sirix.JsonTestHelper;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.ShardedPageCache;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.pax.RegionTable;
import io.sirix.page.chunked.ChunkedPageGenerator.Body;
import io.sirix.page.chunked.ChunkedPageGenerator.Hash;
import io.sirix.page.chunked.ChunkedPageGenerator.Names;
import io.sirix.page.chunked.ChunkedPageGenerator.ParentKeys;
import io.sirix.page.chunked.ChunkedPageGenerator.PathKeys;
import io.sirix.page.chunked.ChunkedPageGenerator.Recipe;
import io.sirix.page.chunked.ChunkedPageGenerator.Shape;
import io.sirix.page.chunked.ChunkedPageGenerator.Sizes;
import io.sirix.page.chunked.ChunkedPageGenerator.Values;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.MemorySegment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-202 — the frame bytes of a cache are the allocator frames its entries hold. A record page
 * loaded lazily holds the chunks it has not expanded as heap arrays, and its region table holds the
 * payloads it has not materialized the same way, all inside what the page reports as its memory
 * size. Those bytes weigh on a cap, free no frame when the page goes, and must therefore count
 * neither in the cache's frame bytes nor in what byte relief reports it freed.
 *
 * <p>
 * The oracle is the allocator's own slot accounting, not the accessor the cache subtracts: the
 * frames the page holds are the live slot bytes it added when it was loaded, and after the eviction
 * the allocator has exactly those back.
 */
@DisplayName("Chunked page frame bytes")
final class ChunkedPageFrameBytesTest {

  private enum Admission {
    PUT, PUT_IF_ABSENT, COMPUTE, LOAD
  }

  private static final long NO_CAP = 0L;

  /** Chunk target at which 65 small records are framed into more than one chunk. */
  private static final int TARGET_CHUNK_BYTES = 64;

  private static final Recipe CHUNKED = new Recipe(Body.TEMPLATED, Hash.NONE_ZERO, ParentKeys.SEQUENTIAL,
      PathKeys.SINGLE, Values.NUMBERS, Names.ONE, Shape.DENSE, Sizes.SMALL, 65, false);

  private boolean previouslyEnabled;
  private int previousTarget;

  @BeforeEach
  void setUp() {
    Allocators.getInstance().init(2L * 1024 * 1024 * 1024);
    previouslyEnabled = ChunkedBodyConfig.setEnabledForTesting(false);
    previousTarget = ChunkedBodyConfig.targetChunkBytes();
  }

  @AfterEach
  void tearDown() {
    ChunkedBodyConfig.setEnabledForTesting(previouslyEnabled);
    ChunkedBodyConfig.setTargetChunkBytesForTesting(previousTarget);
  }

  private static PageReference keyFor(final long key) {
    return new PageReference().setKey(key).setDatabaseId(0).setResourceId(0);
  }

  /** The bytes of every frame the allocator has handed out and not taken back. */
  private static long liveFrameBytes(final FrameSlotAllocator frames) {
    long bytes = 0L;
    for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
      bytes += frames.liveSlotCount(classIdx) * FrameSlotAllocator.SIZE_CLASSES[classIdx];
    }
    return bytes;
  }

  @ParameterizedTest
  @EnumSource(Admission.class)
  @DisplayName("MEM-202: every admission excludes encoded chunks and arena payloads from frame bytes")
  void whatALazyRecordPageHoldsUnexpandedIsNoFrameByte(final Admission admission) {
    final ResourceConfiguration config = new ResourceConfiguration.Builder(JsonTestHelper.RESOURCE).build();
    ChunkedBodyConfig.setTargetChunkBytesForTesting(TARGET_CHUNK_BYTES);
    final FrameSlotAllocator frames = FrameSlotAllocator.getInstance();
    final MemorySegment wire = ChunkedPageHarness.serializeChunked(config, CHUNKED);

    final long frameBytesBefore = liveFrameBytes(frames);
    final KeyValueLeafPage lazy = ChunkedPageHarness.deserializeLazily(config, wire);
    try {
      // A table's own arena and encoded chunks are two independent non-frame representations.
      // Neither may increase the cache's claim on the allocator's live slots (MEM-202).
      final RegionTable table = RegionTable.newConfinedWriterTable();
      table.set(RegionTable.KIND_BOOLEAN, new byte[23]);
      lazy.setRegionTable(table);
      final long frame = liveFrameBytes(frames) - frameBytesBefore;
      final long size = lazy.getActualMemorySize();
      assertTrue(frame > 0, "a loaded page holds allocator frames");
      assertTrue(lazy.chunkCount() > 1, "the fixture must frame the body into more than one chunk");
      assertTrue(lazy.pendingChunkBytes() > 0, "a lazily loaded page must still hold chunks encoded");
      assertTrue(size > frame, "and counts them, over its frames, in its memory size");

      final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final PageReference key = keyFor(1);
      switch (admission) {
        case PUT -> cache.put(key, lazy);
        case PUT_IF_ABSENT -> cache.putIfAbsent(key, lazy);
        case COMPUTE -> cache.get(key, (_, _) -> lazy);
        case LOAD -> {
          cache.getOrLoadAndGuard(key, _ -> lazy);
          lazy.releaseGuard();
        }
      }

      assertEquals(size, cache.getCurrentWeightBytes(), "what the page holds unexpanded weighs on the cache");
      assertEquals(frame, cache.getCurrentFrameBytes(), "and holds no frame of it");
      assertEquals(frame, cache.evictBytesUnderPressure(1L), "byte relief reports the frames it freed");
      assertEquals(frameBytesBefore, liveFrameBytes(frames), "which are the frames the allocator has back");
      assertEquals(0L, cache.getCurrentFrameBytes(), "the evicted page's frames are given back");
      assertEquals(0L, cache.getCurrentWeightBytes(), "and so is the rest of its weight");
    } finally {
      lazy.close();
    }
  }
}
