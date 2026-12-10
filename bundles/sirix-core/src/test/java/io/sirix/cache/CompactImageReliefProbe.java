/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.budget.WorkCounter;
import io.sirix.budget.WorkProbe;
import io.sirix.cache.CompactImagePool.Block;
import io.sirix.cache.CompactImagePool.Relief;
import io.sirix.cache.CompactImagePool.ScratchImage;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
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
 * real {@link ShardedPageCache#evictOneCompactImageOfClass(int)} of a real compact half, wrapped to
 * count the calls, and the entries are counted where the scan asks each page it visits for its
 * block class ({@link CacheablePage#holdsCompactImageBlockOfClass(int)}), which is one
 * {@code map.compute} of the scan. The lease itself goes through the pool entry the HOT-leaf decode
 * uses ({@code CompactImagePool.leaseImage}), with the same scratch fallback.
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

  private long reliefCalls;

  private long entriesVisited;

  private boolean open;

  private final WorkCounter reliefCounter = WorkCounter.alwaysOn("compactImageReliefCalls",
      "one call into the engine's compact-image relief after a refused pool lease", () -> reliefCalls);

  private final WorkCounter entriesCounter = WorkCounter.alwaysOn("compactHalfEntriesVisited",
      "one cached page the relief's eviction scan asked for its compact-image block class", () -> entriesVisited);

  private CompactImageReliefProbe(final long shareBytes) {
    pool = new CompactImagePool(allocator, shareBytes);
    relief = classIndex -> {
      reliefCalls++;
      return compactHalf.evictOneCompactImageOfClass(classIndex);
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
    final int classIndex = CompactImagePool.classIndexFor((int) Math.max(1L, imageBytes));
    for (int page = 1; page <= pages; page++) {
      final Block block = withBlocks
          ? pool.lease(Math.max(1L, imageBytes))
          : null;
      if (withBlocks && block == null) {
        throw new IllegalStateException("the share carves no block for a warm page of " + imageBytes + " bytes");
      }
      final CachedImagePage image = new CachedImagePage(page, Math.max(1L, imageBytes), classIndex, block);
      compactHalf.put(MemCachePageStub.keyOf(page), image);
      // A cached compact page is hot from its first hit, which is what makes a scan take two passes.
      image.markAccessed();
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

  /**
   * A cached compact image: it reports the block class the relief asks for, counts every such
   * question the scan puts to it, and gives its block back when it is torn down.
   */
  private final class CachedImagePage implements CacheablePage {

    private final long pageKey;

    private final long imageBytes;

    private final int classIndex;

    private @Nullable Block block;

    private boolean hot;

    private int guards;

    private boolean closed;

    private volatile @Nullable PageReference cacheKey;

    private CachedImagePage(final long pageKey, final long imageBytes, final int classIndex,
        final @Nullable Block block) {
      this.pageKey = pageKey;
      this.imageBytes = imageBytes;
      this.classIndex = classIndex;
      this.block = block;
    }

    @Override
    public long getActualMemorySize() {
      return imageBytes;
    }

    @Override
    public synchronized boolean holdsCompactImageBlockOfClass(final int asked) {
      entriesVisited++;
      return !closed && block != null && asked == classIndex;
    }

    @Override
    public void markAccessed() {
      hot = true;
    }

    @Override
    public boolean isHot() {
      return hot;
    }

    @Override
    public void clearHot() {
      hot = false;
    }

    @Override
    public synchronized boolean acquireGuard() {
      if (closed) {
        return false;
      }
      guards++;
      return true;
    }

    @Override
    public synchronized void releaseGuard() {
      guards--;
    }

    @Override
    public synchronized int getGuardCount() {
      return guards;
    }

    @Override
    public synchronized boolean isClosed() {
      return closed;
    }

    @Override
    public void markOrphaned() {
      // Teardown happens in close(); these pages are never guarded while the scan runs.
    }

    @Override
    public synchronized void close() {
      if (closed) {
        return;
      }
      closed = true;
      final Block held = block;
      block = null;
      if (held != null) {
        held.close();
      }
    }

    @Override
    public void incrementVersion() {
      // No version-dependent readers in this fixture.
    }

    @Override
    public long getPageKey() {
      return pageKey;
    }

    @Override
    public PageReference lastCacheKey() {
      return cacheKey;
    }

    @Override
    public void setLastCacheKey(final PageReference key) {
      cacheKey = key;
    }

    @Override
    public int getRevision() {
      return 1;
    }

    @Override
    public IndexType getIndexType() {
      return IndexType.DOCUMENT;
    }
  }
}
