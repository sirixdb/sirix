package io.sirix.cache;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.RetainedHeap;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.interfaces.IndexRootPage;
import io.sirix.settings.Constants;
import io.sirix.utils.ConfigurationProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;

public final class PageCache implements Cache<PageReference, Page> {

  private static final Logger LOGGER = LoggerFactory.getLogger(PageCache.class);

  private static final boolean SCAN_DIAGNOSTICS = Boolean.getBoolean("sirix.validTime.scanDiag");

  private static final class Diagnostics {
    private static final LongAdder INDEX_ROOT_LOADS = new LongAdder();
  }

  public static long indexRootLoads() {
    return Diagnostics.INDEX_ROOT_LOADS.sum();
  }

  private final com.github.benmanes.caffeine.cache.Cache<PageReference, Page> cache;

  /** System property to override the {@link PageCache} entry-count cap. */
  public static final String MAX_ENTRIES_PROPERTY = "sirix.cache.page.max.entries";

  /** Legacy byte knob; interpreted as one entry per 1,000 bytes, not a measured heap limit. */
  public static final String LEGACY_BYTES_PROPERTY = "sirix.cache.page";

  public static final long LEGACY_BYTES_PER_ENTRY = 1_000;

  /** Default entry-count cap. */
  public static final int DEFAULT_MAX_ENTRIES = 50_000;

  /**
   * The map entry, its table slot, the policy node and the key a cached page needs besides itself.
   */
  private static final long ENTRY_OVERHEAD_BYTES = 2L * RetainedHeap.OBJECT_BYTES;

  private final int maxEntries;

  private final long maxBytes;

  /** The smallest weight of an entry: at this weight {@link #maxEntries} pages fill the cache. */
  private final long minWeight;

  /**
   * Bytes that cached pages may keep alive without being charged: what evicted pages hold that
   * another cached page may still point at, and what cached pages grew by.
   */
  private final AtomicLong unchargedBytes = new AtomicLong();

  /** The part of the budget left free for {@link #unchargedBytes}. */
  private final long unchargedLimit;

  private final ReentrantLock settling = new ReentrantLock();

  /**
   * Create a PageCache with an explicit entry-count cap and the byte budget of the running JVM.
   *
   * @param maxEntries the maximum number of cached pages; must be positive.
   */
  public PageCache(final int maxEntries) {
    this(maxEntries, HeapCacheBudget.global().parentPageBytes());
  }

  /**
   * Create a PageCache with both limits.
   *
   * @param maxEntries the maximum number of cached pages; must be positive
   * @param maxBytes the Java heap the cached pages may keep alive; zero caches nothing
   */
  // spec: MEM-303
  PageCache(final int maxEntries, final long maxBytes) {
    if (maxEntries <= 0) {
      throw new IllegalArgumentException("maxEntries must be > 0, got " + maxEntries);
    }
    if (maxBytes < 0) {
      throw new IllegalArgumentException("maxBytes must be >= 0, got " + maxBytes);
    }
    this.maxEntries = maxEntries;
    this.maxBytes = maxBytes;
    unchargedLimit = maxBytes / 8;
    // One policy enforces both limits: an entry weighs its bytes, but never less than an equal share of
    // the budget, so maxEntries of the smallest entries fill it.
    final long chargeable = maxBytes - unchargedLimit;
    minWeight = Math.clamp(chargeable / maxEntries, 1L, Integer.MAX_VALUE);
    cache = Caffeine.newBuilder()
                    .maximumWeight(Math.min(chargeable, minWeight * maxEntries))
                    .weigher(this::weightOf)
                    .removalListener(this::removed)
                    .executor(Runnable::run) // an admission has evicted, and counted that, when it returns
                    .recordStats()
                    .build();
    LOGGER.info("PageCache created with maxEntries: {}", maxEntries);
  }

  private int weightOf(final PageReference key, final Page page) {
    return (int) Math.clamp(retainedBytes(key, page), minWeight, Integer.MAX_VALUE);
  }

  /**
   * What the entry keeps alive: the page and its key. Bounded work, on admission and eviction only.
   */
  private static long retainedBytes(final PageReference key, final Page page) {
    return ENTRY_OVERHEAD_BYTES + RetainedHeap.ofReference(key) + page.retainedHeapBytes();
  }

  /** Runs after a page was evicted, removed or replaced, on the thread that did it. */
  private void removed(final PageReference key, final Page page, final RemovalCause cause) {
    assert key != null;
    assert page != null;
    key.clearPageIfSame(page);
    unchargedBytes.addAndGet(retainedBytes(key, page)); // another cached page may still point at it

    if (page instanceof KeyValueLeafPage keyValueLeafPage) {
      if (keyValueLeafPage.getGuardCount() > 0) {
        LOGGER.trace("PageCache: Page {} has active guards ({}), skipping close (cause={})", key.getKey(),
            keyValueLeafPage.getGuardCount(), cause);
        return;
      }
      keyValueLeafPage.close();
    }
  }

  /**
   * Bring the cache back inside its budget after an entry was put in, so that the bound holds when
   * the admission returns.
   */
  private void settle() {
    do {
      cache.cleanUp(); // waits for an eviction of another thread, where the admission did not
    } while (sweepIfOwed());
  }

  private boolean sweepIfOwed() {
    if (!owesSweep()) {
      return false;
    }
    settling.lock();
    try {
      if (owesSweep()) {
        chargeWhatIsRetained();
      }
    } finally {
      settling.unlock();
    }
    return true;
  }

  private boolean owesSweep() {
    return unchargedBytes.get() > unchargedLimit;
  }

  /**
   * One pass over the cached pages: release every evicted page one of them still points at, and weigh
   * again every page that grew. Pages that point at record pages alone do neither and are passed
   * over: they hold nearly all references of a long history, and walking those would cost more than
   * reading the evicted pages again.
   */
  private void chargeWhatIsRetained() {
    // A page is counted after it left the cache: one counted before the reset is not taken for a cached
    // page below, and one counted later is swept again.
    unchargedBytes.set(0);
    final Set<Page> cached = Collections.newSetFromMap(new IdentityHashMap<>());
    cached.addAll(cache.asMap().values());
    for (final Map.Entry<PageReference, Page> entry : cache.asMap().entrySet()) {
      final Page page = entry.getValue();
      if (page.pointsAtRecordPagesOnly()) {
        continue;
      }
      releaseUncachedParents(page, cached);
      final OptionalInt charged = cache.policy().eviction().orElseThrow().weightOf(entry.getKey());
      if (charged.isPresent() && charged.getAsInt() != weightOf(entry.getKey(), page)) {
        cache.asMap().computeIfPresent(entry.getKey(), (_, current) -> current); // weighs the entry again
      }
    }
  }

  /** Leaf pages stay: they hold frames, and their own caches release them. */
  private static void releaseUncachedParents(final Page page, final Set<Page> cached) {
    final List<PageReference> references = page.getReferences();
    for (int i = 0, size = references.size(); i < size; i++) {
      final PageReference reference = references.get(i);
      if (reference == null || reference.getKey() == Constants.NULL_ID_LONG) {
        continue; // without a storage key the pointer is the only way to the page
      }
      final Page child = reference.getPage();
      if (child != null && !(child instanceof KeyValueLeafPage) && !(child instanceof HOTLeafPage)
          && !cached.contains(child)) {
        reference.clearPageIfSame(child);
      }
    }
  }

  @Override
  public void cachedPageGrew(final long bytes) {
    unchargedBytes.addAndGet(bytes);
    if (owesSweep()) {
      settle();
    }
  }

  @Override
  public void swizzled(final PageReference key, final Page page) {
    if (cache.policy().getIfPresentQuietly(key) != page) {
      // Evicted before the reference pointed at it, so its eviction may have been settled already. The
      // next page put in settles it again.
      unchargedBytes.addAndGet(retainedBytes(key, page));
    }
  }

  /**
   * Compatibility estimate of the entry-count cap: one entry per 1,000 bytes (minimum one entry). It
   * is no byte budget; that is {@link HeapCacheBudget#parentPageBytes()} here too. The explicit entry
   * property wins over the deprecated byte property, which in turn wins over this constructor
   * argument.
   *
   * @param maxWeight legacy estimated byte budget; must be positive
   */
  public PageCache(final long maxWeight) {
    this(resolveMaxEntries(maxWeight));
  }

  static int resolveMaxEntries(final long maxWeightBytes) {
    if (maxWeightBytes <= 0) {
      throw new IllegalArgumentException("Metadata cache byte estimate must be positive: " + maxWeightBytes);
    }
    if (System.getProperty(MAX_ENTRIES_PROPERTY) != null) {
      return ConfigurationProperties.positiveInt(MAX_ENTRIES_PROPERTY, DEFAULT_MAX_ENTRIES);
    }
    final long bytes = ConfigurationProperties.positiveBytes(LEGACY_BYTES_PROPERTY, maxWeightBytes);
    final long entries = Math.max(1, bytes / LEGACY_BYTES_PER_ENTRY);
    if (entries > Integer.MAX_VALUE) {
      throw new IllegalArgumentException(LEGACY_BYTES_PROPERTY + "=" + bytes + " exceeds the maximum entry count; use "
          + MAX_ENTRIES_PROPERTY + " in [1, 2147483647]");
    }
    return (int) entries;
  }

  /** The entry-count cap. */
  public int maxEntries() {
    return maxEntries;
  }

  /** The Java heap the cached pages may keep alive. */
  public long maxBytes() {
    return maxBytes;
  }

  /** What the cached pages are charged with at the moment, at most {@link #maxBytes()}. */
  public long chargedBytes() {
    return cache.policy().eviction().orElseThrow().weightedSize().orElseThrow();
  }

  @Override
  public ConcurrentMap<PageReference, Page> asMap() {
    return cache.asMap();
  }

  @Override
  public void putIfAbsent(PageReference key, Page value) {
    assert !(value instanceof KeyValueLeafPage) || !value.isClosed();
    if (isCacheablePageType(key, value)) {
      cache.asMap().putIfAbsent(key, value);
      settle();
    }
  }

  @Override
  public Page get(PageReference key, BiFunction<? super PageReference, ? super Page, ? extends Page> mappingFunction) {
    // Fast path. asMap().compute() locks the key's bin AND invokes the mapping function
    // unconditionally — including on a hit. Every caller here is a pure load-if-absent
    // ((_, _) -> pageReader.read(...)), so going through compute() re-read and re-deserialized a
    // page that was already cached, then overwrote the cache entry with the fresh copy: the cache
    // kept the page alive but never saved the I/O it exists to save. getIfPresent is lock-free.
    final Page hit = cache.getIfPresent(key);
    if (hit != null && !hit.isClosed()) {
      return hit;
    }
    // Miss (or a page closed by an in-flight eviction, which must not be handed out): compute
    // under the bin lock so concurrent misses on the same reference read once. The type policy is
    // enforced here exactly as in put() — a disallowed page never enters the map, but the computed
    // page is still returned to the caller.
    final Page[] computed = new Page[1];
    cache.asMap().compute(key, (k, v) -> {
      if (v != null && !v.isClosed()) {
        computed[0] = v;
        return v;
      }
      final Page page = mappingFunction.apply(k, v);
      computed[0] = page;
      if (SCAN_DIAGNOSTICS && isIndexRootPage(page)) {
        Diagnostics.INDEX_ROOT_LOADS.increment();
      }
      return isCacheablePageType(k, page)
          ? page
          : null;
    });
    if (isCacheablePageType(key, computed[0])) {
      settle();
    }
    return computed[0];
  }

  /**
   * Index roots are admitted only under detached revision-scoped keys. Writer-backed loads use
   * ordinary keys and stay private. All admission routes consult this same policy.
   */
  private static boolean isCacheablePageType(final PageReference key, final Page page) {
    return page != null && !(page instanceof RevisionRootPage) && (!isIndexRootPage(page) || key.isRevisionCacheKey());
  }

  /**
   * Whether the page is one of the {@link RevisionRootPage}'s direct children whose OWN references
   * are the roots of the per-revision index trees.
   *
   * <p>
   * These are not merely "mutable". Index creation decides whether a tree already exists by probing
   * whether the corresponding slot carries a key, so one shared instance makes a writer observe
   * another transaction's half-built root and skip creating its own — surfacing far away as an index
   * that silently lacks entries. On the read side, sharing one instance across revisions lets a
   * time-travel read of revision N follow revision N+1's index root and see entries that did not
   * exist yet.
   *
   * <p>
   * Index-root implementations declare this ownership through {@link IndexRootPage}. Checking the
   * shared marker avoids linking every optional index implementation on ordinary page-cache reads.
   */
  private static boolean isIndexRootPage(final Page page) {
    return page instanceof IndexRootPage;
  }

  @Override
  public void clear() {
    cache.invalidateAll();
  }

  /**
   * Evict all HOTLeafPages from the cache under memory pressure. Called by the allocator's
   * PressureListener when off-heap budget is exhausted — HOTLeafPages each hold a 65 KB MemorySegment
   * that counts against the global budget. The removal listener fires synchronously on invalidate,
   * closing each page and returning its slot to the allocator.
   */
  public void evictHOTLeafPages() {
    for (final var entry : cache.asMap().entrySet()) {
      if (entry.getValue() instanceof HOTLeafPage) {
        cache.invalidate(entry.getKey());
      }
    }
  }

  @Override
  public Page get(PageReference key) {
    var page = cache.getIfPresent(key);
    return page;
  }

  @Override
  public void put(PageReference key, Page value) {
    assert !(value instanceof KeyValueLeafPage);

    // PageCache is for metadata/indirect pages ONLY, not KeyValueLeafPages
    // KeyValueLeafPages should go in RecordPageCache or RecordPageFragmentCache
    if (value instanceof KeyValueLeafPage) {
      throw new IllegalArgumentException(
          "KeyValueLeafPages must not be stored in PageCache! Use RecordPageCache instead.");
    }

    if (isCacheablePageType(key, value)) {
      assert key.getKey() != Constants.NULL_ID_LONG;
      cache.put(key, value);
      settle();
    }
  }

  @Override
  public void putAll(Map<? extends PageReference, ? extends Page> map) {
    map.forEach(this::put);
  }

  @Override
  public void toSecondCache() {
    throw new UnsupportedOperationException();
  }

  @Override
  public Map<PageReference, Page> getAll(Iterable<? extends PageReference> keys) {
    return cache.getAllPresent(keys);
  }

  @Override
  public void remove(PageReference key) {
    cache.invalidate(key);
  }

  @Override
  public void cleanUp() {
    cache.cleanUp();
  }

  @Override
  public void close() {}

  /**
   * Get cache statistics for diagnostics.
   */
  public CacheStatistics getStatistics() {
    CacheStats caffeineStats = cache.stats();

    int totalPages = 0;
    long totalWeight = 0;

    for (Page page : cache.asMap().values()) {
      if (page instanceof KeyValueLeafPage kvPage) {
        totalPages++;
        long weight = kvPage.getActualMemorySize();
        totalWeight += weight;
        // Guard counts available via kvPage.getGuardCount() for per-page protection tracking
      }
    }

    return new CacheStatistics(totalPages, 0, // pinnedPages
        totalPages, totalWeight, 0, // pinnedWeight
        totalWeight, caffeineStats.hitCount(), caffeineStats.missCount(), caffeineStats.evictionCount());
  }

  /**
   * Cache statistics for diagnostics.
   */
  public record CacheStatistics(int totalPages, int pinnedPages, int unpinnedPages, long totalWeightBytes,
      long pinnedWeightBytes, long unpinnedWeightBytes, long hitCount, long missCount, long evictionCount) {
    @Override
    public String toString() {
      return String.format(
          "CacheStats[pages=%d (pinned=%d, unpinned=%d), " + "weight=%.2fMB (pinned=%.2fMB, unpinned=%.2fMB), "
              + "hits=%d, misses=%d, evictions=%d, hit-rate=%.1f%%]",
          totalPages, pinnedPages, unpinnedPages, totalWeightBytes / (1024.0 * 1024.0),
          pinnedWeightBytes / (1024.0 * 1024.0), unpinnedWeightBytes / (1024.0 * 1024.0), hitCount, missCount,
          evictionCount, (hitCount + missCount) > 0
              ? 100.0 * hitCount / (hitCount + missCount)
              : 0.0);
    }
  }
}
