/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.budget.WorkCounter;
import io.sirix.budget.WorkProbe;
import io.sirix.cache.CompactImagePool.Block;
import io.sirix.cache.CompactImagePool.Relief;
import io.sirix.cache.CompactImagePool.ScratchImage;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/**
 * The compact-image relief as counted work: how often a compact decode the pool refuses asks the
 * engine's compact half for relief, and how many of that half's entries the resulting eviction scan
 * visits.
 *
 * <p>
 * Both figures come from decorators of the real components, never from a model: the relief is the
 * real {@link ShardedPageCache#evictOneCompactImageOfClass(CompactImagePool, int)} of a real
 * compact half, wrapped to count the calls, and the entries are counted where the scan asks each
 * page it visits for its block class ({@link CacheablePage#holdsCompactImageBlockOfClass(int)}), or
 * finds it guarded and asks no further ({@link CompactImagePageStub}), which is one map operation
 * of the scan. The lease itself goes through the pool entry the HOT-leaf decode uses
 * ({@code CompactImagePool.leaseImage}), with the same scratch fallback.
 *
 * <p>
 * The fixture lives in this package because the pool's constructor and that lease entry are
 * package-private on purpose; the class is public so the work budget in {@code io.sirix.budget} can
 * capture through it, as {@link WorkProbe} prescribes.
 */
public final class CompactImageReliefProbe implements WorkProbe {

  private static final long ALLOCATOR_BYTES = 32L * 1024L * 1024L;

  private static final long COMPACT_HALF_BYTES = 64L * 1024L * 1024L;

  private final FrameSlotAllocator allocator = new FrameSlotAllocator(ALLOCATOR_BYTES);

  private final ShardedPageCache<CacheablePage> compactHalf = new ShardedPageCache<>(COMPACT_HALF_BYTES);

  private final CompactImagePool pool;

  private final Relief relief;

  private final List<Block> leased = new ArrayList<>();

  private final List<ScratchImage> fallbacks = new ArrayList<>();

  private final List<CompactImagePageStub> cached = new ArrayList<>();

  private long reliefCalls;

  private long entriesVisited;

  private boolean open;

  private final WorkCounter reliefCounter = WorkCounter.alwaysOn("compactImageReliefCalls",
      "one call into the engine's compact-image relief after a refused pool lease", () -> reliefCalls);

  private final WorkCounter entriesCounter = WorkCounter.alwaysOn("compactHalfEntriesVisited",
      "one cached page the relief's eviction scan found guarded or asked for its compact-image block class",
      () -> entriesVisited);

  private CompactImageReliefProbe(final long shareBytes) {
    pool = new CompactImagePool(allocator, shareBytes);
    relief = classIndex -> {
      reliefCalls++;
      return compactHalf.evictOneCompactImageOfClass(pool, classIndex);
    };
  }

  /**
   * A fixture whose pool has {@code shareBytes} as its {@code HOT_IMAGES} share. A zero share carves
   * no block at all, as the supported {@code sirix.hotHeapCache.maxBytes=0} override leaves it.
   */
  public static CompactImageReliefProbe withShare(final long shareBytes) {
    return new CompactImageReliefProbe(shareBytes);
  }

  /** The unit the pool's account grows in; one of them holds four blocks of a 64 KiB image. */
  public static long slabUnitBytes() {
    return CompactImagePool.slabUnitBytes();
  }

  /** Calls into the engine's compact-image relief. */
  public WorkCounter reliefCalls() {
    return reliefCounter;
  }

  /** Compact-half entries the relief's eviction scan visited. */
  public WorkCounter entriesVisited() {
    return entriesCounter;
  }

  @Override
  public List<WorkCounter> counters() {
    return List.of(reliefCounter, entriesCounter);
  }

  @Override
  public void open() {
    if (open) {
      throw new IllegalStateException("the compact-image relief probe is already open");
    }
    reliefCalls = 0;
    entriesVisited = 0;
    open = true;
  }

  @Override
  public void close() {
    open = false;
  }

  /**
   * Lease every block the pool's class for {@code imageBytes} can carve, so that the next decode of
   * that class is refused with the class's blocks all taken.
   *
   * @return the blocks leased; empty when the share carves none
   */
  public int leaseEveryBlockOfClass(final long imageBytes) {
    final int before = leased.size();
    Block block;
    while ((block = pool.lease(Math.max(1L, imageBytes))) != null) {
      leased.add(block);
    }
    return leased.size() - before;
  }

  /**
   * Cache {@code pages} warm images in the compact half, each holding a block of the class that
   * serves {@code imageBytes} when {@code withBlocks}, and none when not: what the half holds when
   * the account refused every compact image (the heap-resident images it keeps with them).
   */
  public void warmCompactHalf(final int pages, final long imageBytes, final boolean withBlocks) {
    for (int page = 1; page <= pages; page++) {
      final Block block = withBlocks
          ? pool.lease(Math.max(1L, imageBytes))
          : null;
      if (withBlocks && block == null) {
        throw new IllegalStateException("the share carves no block for a warm page of " + imageBytes + " bytes");
      }
      cacheWarmImage(imageBytes, block);
    }
  }

  /**
   * Cache warm images of the class that serves {@code imageBytes} until the pool refuses one more, so
   * that cached images hold every block of the class and the next decode of it is refused.
   *
   * @return the images cached
   */
  public int warmCompactHalfUntilRefused(final long imageBytes) {
    int images = 0;
    Block block;
    while ((block = pool.lease(Math.max(1L, imageBytes))) != null) {
      cacheWarmImage(imageBytes, block);
      images++;
    }
    return images;
  }

  private void cacheWarmImage(final long imageBytes, final @Nullable Block block) {
    final long bytes = Math.max(1L, imageBytes);
    final CompactImagePageStub image =
        new CompactImagePageStub(cached.size() + 1L, bytes, block, _ -> entriesVisited++);
    cached.add(image);
    compactHalf.put(MemCachePageStub.keyOf(image.getPageKey()), image);
    // A cached compact page is hot from its first hit, which is what makes a scan take two passes.
    image.markAccessed();
  }

  /** Guard every cached image, as readers of all of them would. */
  public void guardCachedImages() {
    for (final CompactImagePageStub image : cached) {
      if (!image.acquireGuard()) {
        throw new IllegalStateException("cached image " + image.getPageKey() + " is closed");
      }
    }
  }

  /**
   * One compact decode of {@code imageBytes} through the engine's lease entry, as the HOT-leaf decode
   * performs it.
   *
   * @return whether it had to fall back to a scratch lease outside the account
   */
  public boolean decodeFallsBackToScratch(final long imageBytes) {
    final Block block = CompactImagePool.leaseImage(pool, relief, imageBytes);
    if (block != null) {
      leased.add(block);
      return false;
    }
    final ScratchImage scratch = CompactImagePool.scratchImage(imageBytes);
    fallbacks.add(scratch);
    return scratch.isHeld();
  }

  /** Pages the compact half still holds. */
  public long cachedPages() {
    return compactHalf.size();
  }

  /** Release every lease, the compact half, the pool and its allocator. */
  public void dispose() {
    close();
    for (final ScratchImage fallback : fallbacks) {
      fallback.run();
    }
    fallbacks.clear();
    compactHalf.clear();
    for (final Block block : leased) {
      block.close();
    }
    leased.clear();
    pool.shutdown();
    allocator.shutdown();
  }
}
