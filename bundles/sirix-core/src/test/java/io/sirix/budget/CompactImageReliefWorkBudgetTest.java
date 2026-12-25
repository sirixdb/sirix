/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.cache.CompactImageReliefProbe;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Work budget for the compact-image relief on the HOT projection read path (MEM-301, MEM-304).
 *
 * <p>
 * The regression: every compact HOT-leaf decode that the compact-image account refuses asks the HOT
 * fragment cache's compact half to evict one image of the block class it wanted, and that scan
 * takes the cache-wide eviction lock and issues one {@code map.compute} per cached page, twice —
 * once to clear the hot bits of a warm half, once to evict. Where no cached page can hold a block
 * of that class, because the pool's class for the request has carved none (a {@code HOT_IMAGES}
 * share of zero, or a class that never grew), that whole scan can only come back empty, so a
 * refused decode must not start it. Without this budget a decode of such a class costs on the order
 * of the compact half's size, per decode, with the answer unchanged either way.
 *
 * <p>
 * Measured on this fixture (a warm compact half of sixteen pages, one 60,000-byte compact decode):
 * no relief call and no entry visited with a zero share — asking the relief unconditionally makes
 * it one call and 32 entries, both passes over the whole half, since no page of it can hold the
 * block. With a share of one slab unit whose four blocks the cached pages hold: one relief call and
 * five entries visited (four to clear the hot bits, one to evict), and the freed block serves the
 * decode. That second case is this budget's control: it is the same decode on the same fixture, and
 * it proves both counters see the work the first case must not do.
 *
 * <p>
 * The other cases are MEM-304's bound on a class that did carve blocks: one relief examines at most
 * 32 blocks of the refused class and looks at one page twice at most, whatever the half holds. The
 * walk over the whole half that it replaced visited 1,024 entries for one refused decode where
 * readers held guards on all 512 images, 513 where all 512 were in use, and 473 where four images
 * of the class stood beside 448 of another.
 */
@Isolated
final class CompactImageReliefWorkBudgetTest {

  /** A warm compact half: every page of it is a cached compact image of the decode's class. */
  private static final int CACHED_PAGES = 16;

  /** A 60,000-byte image takes a 61,440-byte block, four of which fit one slab unit. */
  private static final long IMAGE_BYTES = 60_000L;

  private static final int BLOCKS_PER_UNIT = 4;

  /**
   * A 4,000-byte image takes a 4,096-byte block, so a few slab units hold several hundred of them.
   */
  private static final long SMALL_IMAGE_BYTES = 4_000L;

  private static final int UNITS = 8;

  /** MEM-304: the blocks one relief examines at most. */
  private static final int EXAMINED_BLOCKS = 32;

  @Test
  @DisplayName("MEM-301: a decode refused by a class that carved no block scans no compact-half entry")
  void aRefusedDecodeOfAClassWithoutBlocksScansNothing() throws Exception {
    final CompactImageReliefProbe probe = CompactImageReliefProbe.withShare(0L);
    try {
      // With a zero share every decode lands in a scratch lease, which the half never retains: its
      // pages are the heap-resident images it keeps beside compact ones, holding no pool block.
      probe.warmCompactHalf(CACHED_PAGES, IMAGE_BYTES, false);
      assertEquals(0, probe.leaseEveryBlockOfClass(IMAGE_BYTES), "a zero share carves no block");

      final WorkCapture.Captured<Boolean> decode =
          WorkCapture.of().with(probe).call(() -> probe.decodeFallsBackToScratch(IMAGE_BYTES));

      assertTrue(decode.result(), "the decode must reach the scratch fallback, or the budget measures another path");
      assertEquals(CACHED_PAGES, probe.cachedPages(), "nothing was evicted");
      decode.work()
            .assertZero(probe.reliefCalls(),
                "a class whose blocks do not exist cannot be relieved, so the decode must not ask")
            .assertZero(probe.entriesVisited(),
                "and no cached page may be visited: that scan is one map compute per entry of the whole half");
    } finally {
      probe.dispose();
    }
  }

  @Test
  @DisplayName("control: a decode refused by a full class relieves it, and both counters see that scan")
  void aRefusedDecodeOfAFullClassStillRelievesIt() throws Exception {
    final CompactImageReliefProbe probe = CompactImageReliefProbe.withShare(CompactImageReliefProbe.slabUnitBytes());
    try {
      probe.warmCompactHalf(BLOCKS_PER_UNIT, IMAGE_BYTES, true);
      assertEquals(0, probe.leaseEveryBlockOfClass(IMAGE_BYTES), "the cached images hold every block of the class");

      final WorkCapture.Captured<Boolean> decode =
          WorkCapture.of().with(probe).call(() -> probe.decodeFallsBackToScratch(IMAGE_BYTES));

      assertFalse(decode.result(), "the evicted image's block serves the decode");
      assertEquals(BLOCKS_PER_UNIT - 1L, probe.cachedPages(), "exactly one cached image was evicted");
      decode.work()
            .assertExactly(probe.reliefCalls(), 1, "a refused lease of a carved class asks the engine once")
            .assertBetween(probe.entriesVisited(), BLOCKS_PER_UNIT + 1L, 2L * BLOCKS_PER_UNIT,
                "the scan clears the hot bits of the warm half before it can evict, and both passes are counted");
    } finally {
      probe.dispose();
    }
  }

  @Test
  @DisplayName("MEM-304: a decode refused while readers hold every image of the class looks at 32 of them")
  void aRefusedDecodeBesideGuardedImagesLooksAtABoundedNumberOfThem() throws Exception {
    final CompactImageReliefProbe probe =
        CompactImageReliefProbe.withShare(UNITS * CompactImageReliefProbe.slabUnitBytes());
    try {
      final int images = warmUntilRefused(probe);
      probe.guardCachedImages();

      final WorkCapture.Captured<Boolean> decode =
          WorkCapture.of().with(probe).call(() -> probe.decodeFallsBackToScratch(SMALL_IMAGE_BYTES));

      assertTrue(decode.result(), "no image could go, so the decode reads through scratch");
      assertEquals(images, probe.cachedPages(), "a guarded image stays");
      decode.work()
            .assertExactly(probe.reliefCalls(), 1, "a refused lease asks for relief once")
            .assertBetween(probe.entriesVisited(), 1L, EXAMINED_BLOCKS,
                "guarded images must not make a refused decode walk the cached " + images);
    } finally {
      probe.dispose();
    }
  }

  @Test
  @DisplayName("MEM-304: a decode refused while every image of the class is in use looks at 33 at most, and gets one")
  void aRefusedDecodeBesideRecentlyUsedImagesLooksAtABoundedNumberOfThem() throws Exception {
    final CompactImageReliefProbe probe =
        CompactImageReliefProbe.withShare(UNITS * CompactImageReliefProbe.slabUnitBytes());
    try {
      final int images = warmUntilRefused(probe);

      final WorkCapture.Captured<Boolean> decode =
          WorkCapture.of().with(probe).call(() -> probe.decodeFallsBackToScratch(SMALL_IMAGE_BYTES));

      assertFalse(decode.result(), "the evicted image's block serves the decode");
      assertEquals(images - 1L, probe.cachedPages(), "exactly one cached image was evicted");
      decode.work()
            .assertExactly(probe.reliefCalls(), 1, "a refused lease asks for relief once")
            .assertBetween(probe.entriesVisited(), 1L, EXAMINED_BLOCKS + 1L,
                "images in use must not make a refused decode walk the cached " + images);
    } finally {
      probe.dispose();
    }
  }

  @Test
  @DisplayName("MEM-304: a decode refused beside many images of another class looks only at those of its own")
  void aRefusedDecodeLooksAtNoImageOfAnotherClass() throws Exception {
    final CompactImageReliefProbe probe =
        CompactImageReliefProbe.withShare(UNITS * CompactImageReliefProbe.slabUnitBytes());
    try {
      probe.warmCompactHalf(BLOCKS_PER_UNIT, IMAGE_BYTES, true);
      final int images = warmUntilRefused(probe) + BLOCKS_PER_UNIT;
      assertEquals(0, probe.leaseEveryBlockOfClass(IMAGE_BYTES), "the cached images hold every block of the class");

      final WorkCapture.Captured<Boolean> decode =
          WorkCapture.of().with(probe).call(() -> probe.decodeFallsBackToScratch(IMAGE_BYTES));

      assertFalse(decode.result(), "the evicted image's block serves the decode");
      assertEquals(images - 1L, probe.cachedPages(), "exactly one cached image was evicted");
      decode.work()
            .assertBetween(probe.entriesVisited(), 1L, BLOCKS_PER_UNIT + 1L,
                "only the class's own " + BLOCKS_PER_UNIT + " images can free a block of it");
    } finally {
      probe.dispose();
    }
  }

  private static int warmUntilRefused(final CompactImageReliefProbe probe) {
    final int images = probe.warmCompactHalfUntilRefused(SMALL_IMAGE_BYTES);
    assertTrue(images > 8 * EXAMINED_BLOCKS, "too few images for the bound to show: " + images);
    return images;
  }
}
