package io.sirix.cache;

import io.sirix.cache.ShardedPageCache.CacheCharge;
import io.sirix.page.PageReference;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The charges a page cache recorded at admission, by key, together with the sum of the heap those
 * charges retain (MEM-202). The sum follows every change of the map, so a cache's frame bytes, its
 * weight without that heap, need no bookkeeping at the places that record, replace, restore or drop
 * a charge.
 *
 * <p>
 * The map change and the update of the sum are two steps: the sum is exact whenever no operation is
 * in flight. A charge without retained heap, which is every charge of a cache that holds no HOT
 * leaf, costs no update of the sum.
 * </p>
 */
final class CacheChargeLedger {

  private final ConcurrentHashMap<PageReference, CacheCharge> charges = new ConcurrentHashMap<>();
  private final AtomicLong retainedHeapBytes = new AtomicLong();

  /** The heap the recorded charges retain. */
  long retainedHeapBytes() {
    return retainedHeapBytes.get();
  }

  @Nullable
  CacheCharge get(final PageReference key) {
    return charges.get(key);
  }

  /** Record {@code charge} for {@code key}. @return the charge it replaced, if any */
  @Nullable
  CacheCharge put(final PageReference key, final CacheCharge charge) {
    final CacheCharge previous = charges.put(key, charge);
    adjust(charge.retainedHeap - heapOf(previous));
    return previous;
  }

  /**
   * Record {@code charge} unless {@code key} has one. @return the charge the key already had, if any
   */
  @Nullable
  CacheCharge putIfAbsent(final PageReference key, final CacheCharge charge) {
    final CacheCharge existing = charges.putIfAbsent(key, charge);
    if (existing == null) {
      adjust(charge.retainedHeap);
    }
    return existing;
  }

  /** Drop the charge of {@code key}. @return the dropped charge, if any */
  @Nullable
  CacheCharge remove(final PageReference key) {
    final CacheCharge previous = charges.remove(key);
    adjust(-heapOf(previous));
    return previous;
  }

  /** Drop the charge of {@code key} only if it is {@code charge}. */
  boolean remove(final PageReference key, final CacheCharge charge) {
    final boolean removed = charges.remove(key, charge);
    if (removed) {
      adjust(-charge.retainedHeap);
    }
    return removed;
  }

  /**
   * Put {@code replacement} in the place of {@code charge} only if {@code key} still has
   * {@code charge}.
   */
  boolean replace(final PageReference key, final CacheCharge charge, final CacheCharge replacement) {
    final boolean replaced = charges.replace(key, charge, replacement);
    if (replaced) {
      adjust(replacement.retainedHeap - charge.retainedHeap);
    }
    return replaced;
  }

  /** Drop every charge. The caller excludes concurrent changes. */
  void clear() {
    charges.clear();
    retainedHeapBytes.set(0L);
  }

  private static long heapOf(@Nullable final CacheCharge charge) {
    return charge != null
        ? charge.retainedHeap
        : 0L;
  }

  private void adjust(final long delta) {
    // Most caches hold no page with retained heap: no shared write for them.
    if (delta != 0) {
      retainedHeapBytes.addAndGet(delta);
    }
  }
}
