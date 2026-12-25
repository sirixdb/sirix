/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.CompactImagePool.Block;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-304 over generated sequences of caching, guarding, using, dropping and relieving, on a real
 * pool and a real compact half.
 *
 * <p>
 * The model is the plain list of images of each class that are cached, with the guards and use
 * marks they carry. It says which image a relief may take and how many looks it has; the order of
 * the blocks inside a class is not part of it, so the property holds for any ring.
 */
final class CompactImageReliefProperty {

  private static final int EXAMINED_BLOCKS = 32;

  /** Two classes that share one account: up to 64 and up to 4 blocks per slab unit. */
  private static final int[] IMAGE_BYTES = {4_000, 60_000};

  private static final long SHARE = 5L * CompactImagePool.slabUnitBytes();

  private static final int OPERATIONS = 10;

  @Property(tries = 300)
  void aReliefTakesOneImageTheModelAllowsWithinItsBound(@ForAll("operations") final List<Integer> operations,
      @ForAll final long seed) {
    final Run run = new Run(new SplittableRandom(seed));
    try {
      for (final int operation : operations) {
        run.apply(operation);
        run.check();
      }
    } finally {
      run.close();
    }
  }

  @Provide
  Arbitrary<List<Integer>> operations() {
    return Arbitraries.integers().between(0, OPERATIONS - 1).list().ofMinSize(1).ofMaxSize(60);
  }

  private static final class Run {
    private final FrameSlotAllocator allocator = new FrameSlotAllocator(32L * 1024L * 1024L);
    private final CompactImagePool pool = new CompactImagePool(allocator, SHARE);
    private final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(64L * 1024L * 1024L);
    private final SplittableRandom random;
    /** The model: the cached images of each class. */
    private final List<List<CompactImagePageStub>> cached = List.of(new ArrayList<>(), new ArrayList<>());
    /** Images dropped from the cache while a reader held them. */
    private final List<CompactImagePageStub> dropped = new ArrayList<>();
    private final List<CompactImagePageStub> looks = new ArrayList<>();
    private long nextKey = 1;

    private Run(final SplittableRandom random) {
      this.random = random;
    }

    private void apply(final int operation) {
      final int kind = random.nextInt(IMAGE_BYTES.length);
      final List<CompactImagePageStub> images = cached.get(kind);
      switch (operation) {
        case 0, 1, 2 -> cacheImages(kind, 1 + random.nextInt(120));
        case 3 -> forSome(images, CompactImagePageStub::acquireGuard);
        case 4 -> images.forEach(CompactImagePageStub::acquireGuard);
        case 5 -> releaseGuards(images);
        case 6 -> forSome(images, CompactImagePageStub::markAccessed);
        case 7 -> drop(images);
        case 8 -> relieve(kind);
        default -> relieveUntilTheRingWentRound(kind);
      }
    }

    private void cacheImages(final int kind, final int count) {
      for (int i = 0; i < count; i++) {
        final Block block = pool.lease(IMAGE_BYTES[kind]);
        if (block == null) {
          return;
        }
        final CompactImagePageStub image = new CompactImagePageStub(nextKey++, IMAGE_BYTES[kind], block, looks::add);
        cache.put(MemCachePageStub.keyOf(image.getPageKey()), image);
        cached.get(kind).add(image);
      }
    }

    private void forSome(final List<CompactImagePageStub> images, final Consumer<CompactImagePageStub> action) {
      for (final CompactImagePageStub image : images) {
        if (random.nextBoolean()) {
          action.accept(image);
        }
      }
    }

    private void releaseGuards(final List<CompactImagePageStub> images) {
      forSome(images, Run::releaseAll);
      dropped.forEach(Run::releaseAll);
      for (final CompactImagePageStub image : dropped) {
        assertTrue(image.isClosed(), "the last guard closes a dropped image");
      }
      dropped.clear();
    }

    private static void releaseAll(final CompactImagePageStub image) {
      while (image.isGuarded()) {
        image.releaseGuard();
      }
    }

    private void drop(final List<CompactImagePageStub> images) {
      if (images.isEmpty()) {
        return;
      }
      final CompactImagePageStub image = images.remove(random.nextInt(images.size()));
      cache.removePage(image);
      // Whoever takes a page out of the cache retires it; a guarded one ends with its last guard.
      image.retire();
      if (image.isGuarded()) {
        dropped.add(image);
      }
    }

    private boolean relieve(final int kind) {
      final List<CompactImagePageStub> images = cached.get(kind);
      final List<CompactImagePageStub> free = images.stream().filter(image -> !image.isGuarded()).toList();
      final List<CompactImagePageStub> marked = free.stream().filter(CompactImagePageStub::isHot).toList();
      final int classIndex = CompactImagePool.classIndexFor(IMAGE_BYTES[kind]);
      final int examined = Math.min(EXAMINED_BLOCKS, pool.blocksOfClass(classIndex));
      looks.clear();

      final boolean relieved = cache.evictOneCompactImageOfClass(pool, classIndex);

      final List<CompactImagePageStub> seen = List.copyOf(looks);
      assertTrue(seen.size() <= examined + 1, () -> seen.size() + " looks for " + examined + " blocks");
      assertTrue(images.containsAll(seen), "a relief looks at cached images of the refused class only");
      final List<CompactImagePageStub> gone = images.stream().filter(CompactImagePageStub::isClosed).toList();
      assertEquals(relieved
          ? 1
          : 0, gone.size(), "a relief evicts one image or reports that it could not");
      final List<CompactImagePageStub> candidates = seen.stream().filter(free::contains).toList();
      assertEquals(!candidates.isEmpty(), relieved, "it evicts exactly when it looked at an unguarded image");
      if (relieved) {
        final CompactImagePageStub evicted = gone.getFirst();
        assertTrue(candidates.contains(evicted), "a guarded image never goes");
        if (marked.contains(evicted)) {
          assertTrue(marked.containsAll(candidates), "an image not used since goes before a used one");
          assertSame(candidates.getFirst(), evicted, "of used ones, the first the relief passed goes");
        }
        images.remove(evicted);
      }
      for (final CompactImagePageStub passed : candidates) {
        assertFalse(passed.isHot(), "an image is spared for its use once");
      }
      return relieved;
    }

    private void relieveUntilTheRingWentRound(final int kind) {
      final boolean possible = cached.get(kind).stream().anyMatch(image -> !image.isGuarded());
      final int blocks = pool.blocksOfClass(CompactImagePool.classIndexFor(IMAGE_BYTES[kind]));
      boolean relieved = false;
      for (int reliefs = Math.ceilDiv(blocks, EXAMINED_BLOCKS); reliefs > 0; reliefs--) {
        relieved |= relieve(kind);
      }
      assertEquals(possible, relieved, "one of ceil(blocks / 32) successive reliefs reaches an image that can go");
    }

    private void check() {
      int held = dropped.size();
      for (final List<CompactImagePageStub> images : cached) {
        held += images.size();
        for (final CompactImagePageStub image : images) {
          assertFalse(image.isClosed(), "only a relief or a drop ends a cached image");
        }
      }
      assertEquals(held, pool.leasedBlockCount(), "every image that ended gave its block back, and no other");
      assertEquals(held - dropped.size(), cache.size(), "the cache holds what the model holds");
    }

    private void close() {
      cached.forEach(images -> images.forEach(Run::releaseAll));
      dropped.forEach(Run::releaseAll);
      cache.clear();
      pool.shutdown();
      allocator.shutdown();
      assertEquals(0L, allocator.getPhysicalMemoryBytes(), "shutdown refunds every slab");
    }
  }
}
