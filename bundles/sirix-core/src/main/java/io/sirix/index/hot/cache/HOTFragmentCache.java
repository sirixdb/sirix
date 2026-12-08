/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.cache;

import io.sirix.cache.Cache;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

/**
 * The raw HOT fragment cache, split by allocation ownership.
 *
 * <p>
 * Allocator-frame images can release frames under allocator pressure; compact images own blocks of
 * the compact-image pool and need a separate budget and sweeper. The compact half is the owner of
 * the pool's images: a lease the pool refuses evicts one of them up to the shortfall, and a scratch
 * image the pool refused is never retained (MEM-301). Lookups consult both halves. Backend
 * selection, byte charges and budget controls are documented in
 * {@code docs/PROJECTION_READ_PERFORMANCE.md}, under Versioned HOT projection slot reads.
 * </p>
 */
public final class HOTFragmentCache implements Cache<PageReference, HOTLeafPage> {
  private final ShardedPageCache<HOTLeafPage> nativeImages;
  private final ShardedPageCache<HOTLeafPage> compactImages;
  private final boolean compactEnabled;

  public HOTFragmentCache(final long nativeMaxWeightBytes, final long heapMaxWeightBytes) {
    nativeImages = new ShardedPageCache<>(nativeMaxWeightBytes);
    if (heapMaxWeightBytes < 0) {
      throw new IllegalArgumentException("Negative compact-image allowance");
    }
    compactImages = new ShardedPageCache<>(heapMaxWeightBytes);
    compactEnabled = heapMaxWeightBytes != 0;
  }

  /**
   * Whether the compact half may retain anything: only a zero allowance disables it. A positive
   * allowance below the compact-image pool's slab unit arrives here in full and retains: the pool
   * clamps that share for its own slabs, not for the caches that share the ceiling and hold heap
   * bytes.
   */
  public boolean compactEnabled() {
    return compactEnabled;
  }

  /** The allocator-frame half, bounded by the off-heap-derived fragment budget. */
  public ShardedPageCache<HOTLeafPage> nativeImages() {
    return nativeImages;
  }

  /**
   * The images allocator pressure cannot reclaim: {@link HOTLeafPage#isCompactImage() compact images}
   * and any heap-resident image. See the class documentation for budget ownership.
   */
  public ShardedPageCache<HOTLeafPage> compactImages() {
    return compactImages;
  }

  private ShardedPageCache<HOTLeafPage> cacheFor(final HOTLeafPage page) {
    // The compact half holds what allocator pressure cannot reclaim: a compact decoded image (a
    // compact-image pool block it owns outright, see HOTLeafPage#isCompactImage) and any
    // heap-resident image.
    return page.isCompactImage() || !page.slots().isNative()
        ? compactImages
        : nativeImages;
  }

  @Override
  public @Nullable HOTLeafPage getAndGuard(final PageReference key) {
    // Compact images first: they answer the requested-slot reads, which is the latency-sensitive path.
    final HOTLeafPage compact = compactImages.getAndGuard(key);
    return compact != null
        ? compact
        : nativeImages.getAndGuard(key);
  }

  @Override
  public @Nullable HOTLeafPage getOrLoadAndGuard(final PageReference key,
      final Function<PageReference, HOTLeafPage> loader) {
    Objects.requireNonNull(loader);
    final HOTLeafPage cached = getAndGuard(key);
    if (cached != null) {
      return cached;
    }
    final HOTLeafPage loaded = loader.apply(key);
    if (loaded == null) {
      return null;
    }
    if (!retainable(loaded)) {
      if (!loaded.acquireGuard()) {
        loaded.retire();
        return null;
      }
      // The reader guard owns this uncached image; retirement closes it on the final release.
      loaded.retire();
      return loaded;
    }
    // The delegate re-probes under its own admission lock, so a concurrent winner is still returned
    // guarded and this caller's image is still reported as the loser.
    return cacheFor(loaded).getOrLoadAndGuard(key, _ -> loaded);
  }

  @Override
  public @Nullable HOTLeafPage get(final PageReference key) {
    final HOTLeafPage compact = compactImages.get(key);
    return compact != null
        ? compact
        : nativeImages.get(key);
  }

  /**
   * Takes over ownership of {@code value}: a half retains it as that entry, or, when neither half may
   * retain it, it is retired at once. A caller must therefore not read {@code value} after a put
   * unless it holds a guard of its own, which defers the teardown to its last release.
   */
  @Override
  public void put(final PageReference key, final HOTLeafPage value) {
    if (retainable(value)) {
      cacheFor(value).put(key, value);
    } else {
      value.retire();
    }
  }

  /**
   * Whether a half may retain {@code page}: not a compact image while the compact half is disabled,
   * and never an image in a scratch lease, which the compact-image account refused (MEM-301).
   */
  private boolean retainable(final HOTLeafPage page) {
    return !page.holdsScratchImage() && (compactEnabled || cacheFor(page) != compactImages);
  }

  /**
   * Every entry through {@link #put(PageReference, HOTLeafPage)}, its ownership transfer included.
   */
  @Override
  public void putAll(final Map<? extends PageReference, ? extends HOTLeafPage> map) {
    map.forEach(this::put);
  }

  @Override
  public Map<PageReference, HOTLeafPage> getAll(final Iterable<? extends PageReference> keys) {
    final Map<PageReference, HOTLeafPage> found = new ConcurrentHashMap<>();
    for (final PageReference key : keys) {
      final HOTLeafPage page = get(key);
      if (page != null) {
        found.put(key, page);
      }
    }
    return found;
  }

  @Override
  public void remove(final PageReference key) {
    final HOTLeafPage removed = removeAndGet(key);
    if (removed != null) {
      removed.retire();
    }
  }

  @Override
  public @Nullable HOTLeafPage removeAndGet(final PageReference key) {
    HOTLeafPage compact = null;
    HOTLeafPage resident = null;
    Throwable failure = null;
    try {
      compact = compactImages.removeAndGet(key);
    } catch (final RuntimeException | Error e) {
      failure = e;
    }
    try {
      resident = nativeImages.removeAndGet(key);
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    final HOTLeafPage result = compact != null
        ? compact
        : resident;
    if (resident != null && resident != result) {
      try {
        resident.retire();
      } catch (final RuntimeException | Error e) {
        failure = ShardedPageCache.retainCleanupFailure(failure, e);
      }
    }
    if (failure != null && result != null) {
      try {
        result.retire();
      } catch (final RuntimeException | Error e) {
        failure = ShardedPageCache.retainCleanupFailure(failure, e);
      }
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
    return result;
  }

  @Override
  public void removePage(final HOTLeafPage value) {
    cacheFor(value).removePage(value);
  }

  @Override
  public ConcurrentMap<PageReference, HOTLeafPage> asMap() {
    // A snapshot, not a live view: the two halves have independent weight accounting, so one mutable
    // union would have to pick a residency for every write it accepted. Callers that sweep take the
    // keys from here and go back through remove/removeAndGet, which route by residency.
    final ConcurrentMap<PageReference, HOTLeafPage> union = new ConcurrentHashMap<>();
    union.putAll(nativeImages.asMap());
    union.putAll(compactImages.asMap());
    return union;
  }

  @Override
  public void clear() {
    Throwable failure = null;
    try {
      compactImages.clear();
    } catch (final RuntimeException | Error e) {
      failure = e;
    }
    try {
      nativeImages.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
  }

  @Override
  public void toSecondCache() {
    throw new UnsupportedOperationException("The HOT fragment cache has no second tier");
  }

  @Override
  public void close() {
    clear();
  }

  public long getCurrentWeightBytes() {
    return nativeImages.getCurrentWeightBytes() + compactImages.getCurrentWeightBytes();
  }

  public long getMaxWeightBytes() {
    return nativeImages.getMaxWeightBytes() + compactImages.getMaxWeightBytes();
  }

  public long size() {
    return nativeImages.size() + compactImages.size();
  }

  public void evictUnderPressure() {
    // Allocator pressure concerns the resident half only; a compact image holds no frame to release.
    nativeImages.evictUnderPressure();
  }
}
