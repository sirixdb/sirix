package io.sirix.cache;

import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Simple page cache with direct eviction control.
 * <p>
 * Uses a single ConcurrentHashMap with clock-based eviction. Simplified from multi-shard design for
 * easier debugging and maintenance.
 * <p>
 * Provides: - Direct control over eviction (guardCount checks) - Clock-based second-chance eviction
 * algorithm - ConcurrentHashMap's built-in lock-free read optimization
 * <p>
 * Inspired by LeanStore/Umbra buffer management architectures.
 * <p>
 * <b>Locking Strategy:</b> - Per-key atomicity via ConcurrentHashMap.compute() - evictionLock
 * prevents concurrent ClockSweeper sweeps - cache hits remain lock-free - a shared lifecycle lock
 * covers only mapping mutations, allowing clear() to establish a quiescent point without
 * serializing normal mutations across keys.
 *
 * @author Johannes Lichtenberger
 */
public final class ShardedPageCache<V extends CacheablePage> implements Cache<PageReference, V> {

  private static final Logger LOGGER = LoggerFactory.getLogger(ShardedPageCache.class);

  static final boolean DEBUG_MEMORY_LEAKS = Boolean.getBoolean("sirix.debug.memoryLeaks");

  /** Stripes of the load lock; a power of two. */
  private static final int LOAD_LOCKS = 4096;

  /**
   * Blocks one compact-image relief examines at most (MEM-304). Enough to pass the guarded fragment
   * chains of several readers at once, few enough that a refused decode stays cheaper than the read
   * it serves.
   */
  private static final int COMPACT_RELIEF_BLOCKS = 32;

  private final ConcurrentHashMap<PageReference, V> map = new ConcurrentHashMap<>();
  private final ConcurrentMap<PageReference, V> readOnlyMap = new ReadOnlyConcurrentMap<>(map);
  private final ReentrantLock evictionLock = new ReentrantLock();
  private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
  /**
   * Locks that make {@link #getOrLoadAndGuard} load a key once, striped by key. A load reads storage
   * and allocates frames, and a refused allocation is relieved by evicting from the caches, this one
   * included, on the loading thread. The load therefore runs under one of these locks and never
   * inside {@code map.compute}: a compute function may not update another mapping of its map, and an
   * eviction holding {@link #evictionLock} may be waiting for the bin that compute locks. Enough
   * stripes that loads of different keys rarely wait for each other's read.
   */
  private final ReentrantLock[] loadLocks = newLoadLocks();
  private final Shard<V> shard;
  /** Preallocated callback + state guarded by evictionLock for allocation-free exact removal. */
  private final BiFunction<PageReference, V, V> conditionalRemovalFunction;
  private CacheablePage conditionalRemovalExpected;
  private boolean conditionalRemovalSucceeded;
  private RetirementFailures conditionalRemovalFailures;
  /** Preallocated callback + state guarded by evictionLock for the assertion-only ownership probe. */
  private final BiFunction<PageReference, V, V> forgottenKeyConfirmation;
  private CacheablePage forgottenKeyExpected;
  private boolean forgottenKeyConfirmed;
  /** Preallocated callback + state guarded by evictionLock for allocation-free clock eviction. */
  private final BiFunction<PageReference, V, V> clockEvictionFunction;
  /**
   * The clock hand of {@link #evictInClockOrder}: where the previous eviction stopped. A weakly
   * consistent iterator stays valid across concurrent puts, removals and resizes, so the hand needs
   * no position to skip to. Guarded by evictionLock.
   */
  private Iterator<PageReference> clockHand;
  private final DeferredRetirements clockFailures = new DeferredRetirements();
  private long clockFreedBytes;
  private boolean clockProgress;
  private boolean clockIgnoresHotBits;
  /** Preallocated callback + state guarded by evictionLock for allocation-free compact relief. */
  private final BiFunction<PageReference, V, V> compactReliefFunction;
  private int compactReliefClass;
  /**
   * Whether a recently used page is spared; the callback reports one it spared in the field below.
   */
  private boolean compactReliefSpares;
  private boolean compactReliefSpared;
  private final long maxWeightBytes;
  private final AtomicLong currentWeightBytes = new AtomicLong(0L);

  /**
   * Weight actually CHARGED per cached entry. Removal/eviction must subtract exactly what insertion
   * added: a page's native size can become 0 once it is closed, and a HOT leaf's composite weight can
   * change before publication, so symmetric weightOf-based accounting drifted upward until the cache
   * was permanently pinned in the severe-eviction branch.
   */
  private final CacheChargeLedger insertedWeights = new CacheChargeLedger();

  /**
   * Identity-stamped charge so a failed admission can never roll back a racing successor's weight.
   */
  static final class CacheCharge {
    final long weight;
    /** The part of {@link #weight} that is no allocator frame (MEM-202). */
    final long nonFrameBytes;

    CacheCharge(long weight, long nonFrameBytes) {
      this.weight = weight;
      this.nonFrameBytes = nonFrameBytes;
    }
  }

  /**
   * Live observational view of the ownership map.
   *
   * <p>
   * Publishing the raw {@link ConcurrentHashMap} would let callers bypass page retirement, swizzle
   * cleanup, exact weight accounting, and the lifecycle lock used by {@link #clear()}.
   * {@link ConcurrentMap} permits implementations to reject optional mutation operations. This
   * wrapper does so for every direct and default-method mutation route, while preserving lock-free
   * reads and weakly consistent iteration. Its collection views are unmodifiable as well, including
   * iterator removal and {@link Map.Entry#setValue(Object)}.
   * </p>
   */
  private static final class ReadOnlyConcurrentMap<K, T> extends AbstractMap<K, T> implements ConcurrentMap<K, T> {

    private final ConcurrentMap<K, T> delegate;
    private final Map<K, T> unmodifiable;

    private ReadOnlyConcurrentMap(final ConcurrentMap<K, T> delegate) {
      this.delegate = delegate;
      unmodifiable = Collections.unmodifiableMap(delegate);
    }

    @Override
    public int size() {
      return delegate.size();
    }

    @Override
    public boolean isEmpty() {
      return delegate.isEmpty();
    }

    @Override
    public boolean containsKey(final Object key) {
      return delegate.containsKey(key);
    }

    @Override
    public boolean containsValue(final Object value) {
      return delegate.containsValue(value);
    }

    @Override
    public T get(final Object key) {
      return delegate.get(key);
    }

    @Override
    public T getOrDefault(final Object key, final T defaultValue) {
      return delegate.getOrDefault(key, defaultValue);
    }

    @Override
    public void forEach(final BiConsumer<? super K, ? super T> action) {
      delegate.forEach(action);
    }

    @Override
    public Set<K> keySet() {
      return unmodifiable.keySet();
    }

    @Override
    public Collection<T> values() {
      return unmodifiable.values();
    }

    @Override
    public Set<Entry<K, T>> entrySet() {
      return unmodifiable.entrySet();
    }

    @Override
    public T put(final K key, final T value) {
      throw readOnly();
    }

    @Override
    public T remove(final Object key) {
      throw readOnly();
    }

    @Override
    public void putAll(final Map<? extends K, ? extends T> mappings) {
      throw readOnly();
    }

    @Override
    public void clear() {
      throw readOnly();
    }

    @Override
    public T putIfAbsent(final K key, final T value) {
      throw readOnly();
    }

    @Override
    public boolean remove(final Object key, final Object value) {
      throw readOnly();
    }

    @Override
    public boolean replace(final K key, final T oldValue, final T newValue) {
      throw readOnly();
    }

    @Override
    public T replace(final K key, final T value) {
      throw readOnly();
    }

    @Override
    public void replaceAll(final BiFunction<? super K, ? super T, ? extends T> function) {
      throw readOnly();
    }

    @Override
    public T computeIfAbsent(final K key, final Function<? super K, ? extends T> mappingFunction) {
      throw readOnly();
    }

    @Override
    public T computeIfPresent(final K key, final BiFunction<? super K, ? super T, ? extends T> remappingFunction) {
      throw readOnly();
    }

    @Override
    public T compute(final K key, final BiFunction<? super K, ? super T, ? extends T> remappingFunction) {
      throw readOnly();
    }

    @Override
    public T merge(final K key, final T value, final BiFunction<? super T, ? super T, ? extends T> remappingFunction) {
      throw readOnly();
    }

    private static UnsupportedOperationException readOnly() {
      return new UnsupportedOperationException("ShardedPageCache.asMap() is read-only; use the cache API");
    }
  }

  /**
   * Slow-miss publication state; the cache-hit path allocates nothing. It also carries the load's
   * retained retirement failures, so one object serves an adoption instead of two.
   */
  private static final class GuardedLoadState<T extends CacheablePage> extends DeferredRetirements {
    /** What the loader returned, before the map decides whether a mapping published meanwhile wins. */
    T loaded;
    T observed;
    boolean observedGuarded;
    boolean retry;
    boolean loadedOffered;
    T candidate;
    T displaced;
    CacheCharge appliedCharge;
    CacheCharge previousCharge;
    boolean chargeAttempted;
    boolean weightCounterAdjusted;
    boolean candidateGuarded;
  }

  /**
   * Pages whose cache ownership has ended, held until their physical close can run outside the
   * cache's locks (MEM-202).
   *
   * <p>
   * Deferring the close is exactly why the ORPHAN MARK cannot wait for it. Between the detachment and
   * the close the entry is unmapped, and {@link #removePage(CacheablePage)} answers "no mapping owns
   * this page" for two states a caller must tell apart: a page this cache just handed over, and a
   * page this cache is still about to close. A thread taking a page private — the HOT copy-on-write,
   * moving a leaf into the transaction-intent log — would keep the second kind and lose its frames to
   * that close. So every page deferred here is marked orphaned while the lock that serialized its
   * detachment is still held, which is what lets the caller reject it. Marking is a flag write on all
   * three page types and takes no monitor, so it does not reintroduce the close-side lock cycle; the
   * deferred {@link CacheablePage#retire()} marks again, idempotently.
   * </p>
   */
  private static class DeferredRetirements extends RetirementFailures {
    private CacheablePage pendingRetire;
    private CacheablePage secondPendingRetire;
    private CacheablePage pendingEvicted;

    private void deferRetire(final CacheablePage page) {
      page.markOrphaned();
      if (pendingRetire == null) {
        pendingRetire = page;
      } else {
        secondPendingRetire = page;
      }
    }

    private void deferEvicted(final CacheablePage page) {
      page.markOrphaned();
      pendingEvicted = page;
    }

    private void retirePending() {
      final CacheablePage page = pendingRetire;
      final CacheablePage second = secondPendingRetire;
      final CacheablePage evicted = pendingEvicted;
      pendingRetire = null;
      secondPendingRetire = null;
      pendingEvicted = null;
      if (page != null) {
        retireDetachedPage(page, this);
      }
      if (second != null && second != page) {
        retireDetachedPage(second, this);
      }
      first = retireEvictedPage(evicted, first);
    }
  }

  /** Failure-only cleanup, including the per-publication ownership transfer, needs no page slots. */
  private static class RetirementFailures {
    Throwable first;

    final void retain(final Throwable failure) {
      first = retainCleanupFailure(first, failure);
    }

    final void throwIfPresent() {
      rethrowCleanupFailure(first);
    }

    /** Hand the retained failure over and forget it, so that one collector serves every eviction. */
    final Throwable take() {
      final Throwable failure = first;
      first = null;
      return failure;
    }

    /**
     * Surface retained retirement failures WITHOUT failing the caller. Budget evictions run inside
     * operations on UNRELATED pages that already succeeded — throwing an arbitrary evicted page's
     * retirement failure at that caller converts background hygiene into a foreground query failure,
     * with the caller's own page left published but its guard released. The failure stays loud: an
     * ERROR log plus a monotonic counter health checks and tests can watch. Operations that own the
     * failed page (clear, close, remove) keep {@link #throwIfPresent()}.
     */
    final void logIfPresent(final String operation) {
      logEvictionRetirementFailure(operation, first);
    }
  }

  /**
   * See {@link RetirementFailures#logIfPresent}; {@code failure} is {@code null} when none was
   * retained.
   */
  private static void logEvictionRetirementFailure(final String operation, final Throwable failure) {
    if (failure != null) {
      EVICTION_RETIREMENT_FAILURES.incrementAndGet();
      LOGGER.error("Page retirement failed during {} — the evicted page's frame may be leaked; "
          + "eviction continued and the triggering operation is unaffected", operation, failure);
    }
  }

  /** Retirement failures surfaced by evictions running on behalf of unrelated operations. */
  private static final AtomicLong EVICTION_RETIREMENT_FAILURES = new AtomicLong();

  /** Monotonic count of eviction-path retirement failures — observability for health checks. */
  public static long evictionRetirementFailureCount() {
    return EVICTION_RETIREMENT_FAILURES.get();
  }

  /** Publish an already-validated weight without re-reading mutable page state. */
  private void chargeWeight(PageReference key, long weight, long nonFrameBytes) {
    final CacheCharge charge = weight > 0
        ? new CacheCharge(weight, nonFrameBytes)
        : null;
    final CacheCharge previous = replaceCharge(key, charge);
    final long delta = weight - chargedWeight(previous);
    if (delta != 0) {
      adjustCurrentWeight(delta);
    }
  }

  /** Install one pre-created charge token, returning the exact token it replaced. */
  private CacheCharge replaceCharge(PageReference key, CacheCharge charge) {
    return charge != null
        ? insertedWeights.put(key, charge)
        : insertedWeights.remove(key);
  }

  private static long chargedWeight(CacheCharge charge) {
    return charge != null
        ? charge.weight
        : 0L;
  }

  /** Stage an identity-addressable charge so a failed CHM publication can restore its predecessor. */
  private void chargeGuardedCandidate(PageReference key, long weight, long nonFrameBytes, GuardedLoadState<?> state) {
    state.appliedCharge = weight > 0
        ? new CacheCharge(weight, nonFrameBytes)
        : null;
    state.previousCharge = insertedWeights.get(key);
    state.chargeAttempted = true;
    final CacheCharge actualPrevious = replaceCharge(key, state.appliedCharge);
    state.previousCharge = actualPrevious;
    final long delta = weight - chargedWeight(actualPrevious);
    if (delta != 0) {
      adjustCurrentWeight(delta);
    }
    state.weightCounterAdjusted = true;
  }

  /** Roll back only this admission's token; an intervening successor charge wins by identity. */
  private void rollbackGuardedCandidateCharge(PageReference key, GuardedLoadState<?> state) {
    if (!state.chargeAttempted) {
      return;
    }

    final CacheCharge applied = state.appliedCharge;
    final CacheCharge previous = state.previousCharge;
    final boolean restored;
    if (applied != null) {
      restored = previous != null
          ? insertedWeights.replace(key, applied, previous)
          : insertedWeights.remove(key, applied);
    } else if (previous != null) {
      restored = insertedWeights.putIfAbsent(key, previous) == null;
    } else {
      restored = true;
    }
    if (restored && state.weightCounterAdjusted) {
      final long delta = chargedWeight(previous) - chargedWeight(applied);
      if (delta != 0) {
        adjustCurrentWeight(delta);
      }
    }
  }

  /**
   * Subtract exactly the charge recorded at insertion (safe for closed/grown pages).
   *
   * @return the frame bytes of the dropped charge, the amount by which
   *         {@link #getCurrentFrameBytes()} fell
   */
  private long unchargeWeight(PageReference key, RetirementFailures failures) {
    try {
      final CacheCharge previous = insertedWeights.remove(key);
      if (previous != null && previous.weight > 0) {
        adjustCurrentWeight(-previous.weight);
        return Math.max(0L, previous.weight - previous.nonFrameBytes);
      }
    } catch (RuntimeException | Error accountingFailure) {
      failures.retain(accountingFailure);
    }
    return 0L;
  }

  /** Forget only the key whose mapping no longer owns this page. */
  private static void forgetCacheKeyIfSame(final PageReference reference, final CacheablePage page) {
    final PageReference remembered = page.lastCacheKey();
    if (remembered != null && (remembered == reference || reference.equals(remembered))) {
      page.setLastCacheKey(null);
    }
  }

  /**
   * Clear only this page's ownership metadata; never erase a replacement's swizzle or key. Each step
   * is contained on its own: a failing key forget must not keep the swizzle pointing at a detached
   * page, and vice versa.
   */
  private static void clearSwizzleIfSame(PageReference reference, CacheablePage page, RetirementFailures failures) {
    try {
      forgetCacheKeyIfSame(reference, page);
    } catch (RuntimeException | Error forgetFailure) {
      failures.retain(forgetFailure);
    }
    try {
      if (page instanceof Page swizzledPage) {
        reference.clearPageIfSame(swizzledPage);
      }
    } catch (RuntimeException | Error swizzleFailure) {
      failures.retain(swizzleFailure);
    }
  }

  /**
   * Retire a page whose cache ownership has ended. A live guard becomes the sole lifecycle owner and
   * performs the deferred physical close on its final release.
   *
   * <p>
   * The retirement is unconditional: {@link CacheablePage#isClosed()} cannot stand in for "already
   * torn down" once the detachment publishes the orphan mark, because a page whose close IS that mark
   * — {@code HOTMiniPage}, which holds no frame to free — then reads as closed with its teardown
   * still owed. {@link CacheablePage#retire()} is idempotent on every page type, so asking twice
   * costs one call on a cold path and asking once too few drops a teardown.
   * </p>
   */
  private static void retireDetachedPage(CacheablePage page, RetirementFailures failures) {
    try {
      page.retire();
    } catch (RuntimeException | Error retirementFailure) {
      failures.retain(retirementFailure);
    }
  }

  /**
   * Remove the cache's ownership and recorded charge after an eviction selected {@code page} under
   * {@code reference}'s map-compute lock, and count the eviction.
   *
   * <p>
   * A guard can arrive after the caller's guard-count check. The detach marks the page orphaned here,
   * under the compute and the eviction lock, so the mapping's absence is never visible without it;
   * the physical close runs after both are released and a late guard holder defers it to its own last
   * release. The page-local version is bumped only when no holder deferred the close.
   * </p>
   */
  private long detachAndUnchargeEvictedPage(PageReference reference, CacheablePage page, DeferredRetirements failures) {
    final long frameBytes;
    failures.deferEvicted(page);
    try {
      clearSwizzleIfSame(reference, page, failures);
    } finally {
      frameBytes = unchargeWeight(reference, failures);
    }
    CACHE_EVICTIONS.increment();
    return frameBytes;
  }

  /**
   * Remove and uncharge {@code expected} only if it is still the exact mapping at {@code key}.
   * Closed-page cleanup is rare and takes the eviction lock; the common removePage path already owns
   * it and calls {@link #removeMappingIfSameWhileLocked(PageReference, CacheablePage)} directly.
   */
  private boolean removeMappingIfSame(PageReference key, CacheablePage expected) {
    evictionLock.lock();
    try {
      return removeMappingIfSameWhileLocked(key, expected);
    } finally {
      evictionLock.unlock();
    }
  }

  /**
   * Exact conditional removal without a per-call holder or capturing lambda allocation. The callback
   * and its mutable success state are cache-owned and serialized by evictionLock. The {@code finally}
   * below restores that state, so the callback's result starts out false on every call and the entry
   * needs no second reset of it.
   */
  private boolean removeMappingIfSameWhileLocked(PageReference key, CacheablePage expected) {
    if (!evictionLock.isHeldByCurrentThread()) {
      throw new IllegalStateException("Exact cache removal requires the eviction lock");
    }
    if (conditionalRemovalExpected != null) {
      throw new IllegalStateException("Nested exact cache removal is not supported");
    }

    final RetirementFailures failures = new RetirementFailures();
    conditionalRemovalExpected = expected;
    conditionalRemovalFailures = failures;
    try {
      map.compute(key, conditionalRemovalFunction);
      failures.throwIfPresent();
      return conditionalRemovalSucceeded;
    } finally {
      conditionalRemovalExpected = null;
      conditionalRemovalSucceeded = false;
      conditionalRemovalFailures = null;
    }
  }

  /** Preallocated {@link ConcurrentHashMap#compute} callback; state is guarded by evictionLock. */
  private V removeExpectedMapping(PageReference reference, V current) {
    if (current != conditionalRemovalExpected) {
      return current;
    }
    clearSwizzleIfSame(reference, current, conditionalRemovalFailures);
    unchargeWeight(reference, conditionalRemovalFailures);
    conditionalRemovalSucceeded = true;
    return null;
  }

  /** Apply an accounting delta without allowing the published byte count to wrap. */
  private void adjustCurrentWeight(long delta) {
    long current;
    long adjusted;
    do {
      current = currentWeightBytes.get();
      if (delta > 0) {
        adjusted = saturatedAdd(current, delta);
      } else {
        // Both operands originate from non-negative recorded weights, so this subtraction cannot
        // overflow a long. Clamp defensively if a racing lifecycle path already removed a charge.
        adjusted = Math.max(0L, current + delta);
      }
    } while (!currentWeightBytes.compareAndSet(current, adjusted));
  }

  // ===== CACHE HIT/MISS INSTRUMENTATION =====
  // Use LongAdder for high-contention counters (better scalability than AtomicLong)
  private static final LongAdder CACHE_HITS = new LongAdder();
  private static final LongAdder CACHE_MISSES = new LongAdder();
  private static final LongAdder CACHE_EVICTIONS = new LongAdder();

  /** Get cache hit count for diagnostics */
  public static long getCacheHits() {
    return CACHE_HITS.sum();
  }

  /** Get cache miss count for diagnostics */
  public static long getCacheMisses() {
    return CACHE_MISSES.sum();
  }

  /** Get cache eviction count for diagnostics */
  public static long getCacheEvictions() {
    return CACHE_EVICTIONS.sum();
  }

  /** Reset cache counters */
  public static void resetCacheCounters() {
    CACHE_HITS.reset();
    CACHE_MISSES.reset();
    CACHE_EVICTIONS.reset();
  }
  // ===== END INSTRUMENTATION =====

  /**
   * Create a new page cache.
   *
   */
  public ShardedPageCache(long maxWeightBytes) {
    this.shard = new Shard(map, evictionLock);
    this.conditionalRemovalFunction = this::removeExpectedMapping;
    this.forgottenKeyConfirmation = this::confirmMappingWithoutCacheKey;
    this.clockEvictionFunction = this::evictAtClockHand;
    this.compactReliefFunction = this::evictCompactImage;
    this.maxWeightBytes = maxWeightBytes;
    LOGGER.info("Created ShardedPageCache (simplified single-map design) with maxWeight={} bytes", maxWeightBytes);
  }

  /**
   * Get the single shard (for ClockSweeper compatibility).
   */
  public Shard<V> getShard(PageReference ref) {
    return shard;
  }

  /**
   * Current tracked weight of cached pages in bytes. Exposed for the metrics SPI
   * ({@code SirixMetricsRegistry}) to publish as a Prometheus gauge.
   */
  public long getCurrentWeightBytes() {
    return currentWeightBytes.get();
  }

  /**
   * The allocator frames the cached pages hold (MEM-202): the weight without the bytes of its entries
   * that are no frame. It is what this cache's share of a byte shortfall is computed from. The two
   * counters are read one after the other, so the value is exact only while the cache is not
   * changing. Every entry counts the frames it held when it was charged, so a region a cached page
   * installs afterwards is missing until that entry is replaced or evicted, and a region table two
   * cached pages retain counts its frames in both their caches (MEM-202's Gap/note).
   */
  public long getCurrentFrameBytes() {
    return Math.max(0L, currentWeightBytes.get() - insertedWeights.nonFrameBytes());
  }

  /** Weight cap in bytes; a non-positive value means no cap (MEM-201). */
  public long getMaxWeightBytes() {
    return maxWeightBytes;
  }

  /**
   * Callback for eviction: adjust the tracked weight and bump the eviction counter.
   */
  void onEvicted(PageReference ref, CacheablePage page) {
    detachAndUnchargeEvictedPage(ref, page, clockFailures);
  }

  Throwable retireEvictedOutsideLock() {
    final CacheablePage page = clockFailures.pendingEvicted;
    clockFailures.pendingEvicted = null;
    if (page == null) {
      return null; // No detach means no retirement failure was recorded for this step.
    }
    final Throwable failure = clockFailures.take();
    evictionLock.unlock();
    try {
      return retireEvictedPage(page, failure);
    } finally {
      evictionLock.lock();
    }
  }

  private static Throwable retireEvictedPage(final CacheablePage page, Throwable failure) {
    if (page == null) {
      return failure;
    }
    try {
      // Unconditional, for the reason given on retireDetachedPage: the detachment's orphan mark can
      // already satisfy isClosed(), and retire() is idempotent.
      page.retire();
    } catch (final RuntimeException | Error retirementFailure) {
      failure = retainCleanupFailure(failure, retirementFailure);
    }
    if (page.isClosed()) {
      try {
        page.incrementVersion();
      } catch (final RuntimeException | Error versionFailure) {
        failure = retainCleanupFailure(failure, versionFailure);
      }
    }
    return failure;
  }

  /**
   * The heap a cached page retains besides its native memory: a HOT leaf's allocation-free estimate,
   * otherwise none. A page weighs its native memory plus this; re-putting a page samples both again
   * and replaces the recorded charge.
   */
  private static long heapBeyondMemorySize(CacheablePage page) {
    return page instanceof HOTLeafPage hotLeafPage
        ? hotLeafPage.estimatedCanonicalCacheRetainedHeapBytes()
        : 0L;
  }

  /**
   * The part of a cached page's memory size that is no allocator frame (MEM-202): of a record page
   * the chunks it still holds encoded and the region payloads its table took from an arena of its
   * own, otherwise none. It is inside {@link CacheablePage#getActualMemorySize()} and so inside the
   * weight already; only the frame bytes have it subtracted.
   */
  private static long nonFrameInsideMemorySize(CacheablePage page) {
    return page instanceof KeyValueLeafPage recordPage
        ? recordPage.nonFrameRetainedBytes()
        : 0L;
  }

  private static long saturatedAdd(long left, long right) {
    try {
      return Math.addExact(left, right);
    } catch (ArithmeticException ignored) {
      return Long.MAX_VALUE;
    }
  }

  /** Record a cleanup failure without allowing self-suppression to replace the primary failure. */
  private static void addSuppressedSafely(Throwable primary, Throwable secondary) {
    if (primary == secondary) {
      return;
    }
    try {
      primary.addSuppressed(secondary);
    } catch (RuntimeException | Error ignored) {
      // Preserve the failure that triggered cleanup even if suppression itself is unavailable.
    }
  }

  public static @Nullable Throwable retainCleanupFailure(final @Nullable Throwable primary,
      final @Nullable Throwable secondary) {
    if (secondary == null) {
      return primary;
    }
    if (primary == null) {
      return secondary;
    }
    addSuppressedSafely(primary, secondary);
    return primary;
  }

  @SuppressWarnings("unchecked")
  public static <T extends Throwable> void rethrowCleanupFailure(final @Nullable Throwable failure) throws T {
    if (failure != null) {
      throw (T) failure;
    }
  }

  /**
   * Shard wrapper for ClockSweeper compatibility. Note: clockHand should only be accessed while
   * holding evictionLock.
   */
  public static final class Shard<V extends CacheablePage> {
    final ConcurrentHashMap<PageReference, V> map;
    final ReentrantLock evictionLock;
    int clockHand; // Only access while holding evictionLock

    Shard(ConcurrentHashMap<PageReference, V> map, ReentrantLock lock) {
      this.map = map;
      this.evictionLock = lock;
      this.clockHand = 0;
    }
  }

  @Override
  public V get(PageReference key) {
    V page = map.get(key);
    if (page != null) {
      if (page.isClosed()) {
        removeMappingIfSame(key, page);
        return null;
      }
      page.markAccessed();
    }
    return page;
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * The mapping function runs inside the map's compute. It must not allocate frames: relieving a
   * refused allocation evicts from this cache, which a compute function may not do. A page that has
   * to be read goes through {@link #getOrLoadAndGuard}.
   * </p>
   */
  @Override
  public V get(PageReference key, BiFunction<? super PageReference, ? super V, ? extends V> mappingFunction) {
    V existing = map.get(key);
    if (existing != null && !existing.isClosed()) {
      existing.markAccessed();
      return existing;
    }

    final RetirementFailures failures = new RetirementFailures();
    final V page;
    lifecycleLock.readLock().lock();
    try {
      page = map.compute(key, (k, existingValue) -> {
        if (existingValue != null && !existingValue.isClosed()) {
          existingValue.markAccessed();
          return existingValue;
        }
        V newPage = mappingFunction.apply(k, existingValue);
        if (newPage != null && !newPage.isClosed()) {
          // Validate and sample the candidate before mutating the old mapping. If HOT cache-shape
          // validation fails, ConcurrentHashMap keeps the existing value and its exact charge intact.
          final long newHeap = heapBeyondMemorySize(newPage);
          final long newWeight = saturatedAdd(newPage.getActualMemorySize(), newHeap);
          final long newNonFrame = newHeap + nonFrameInsideMemorySize(newPage);
          newPage.markAccessed();
          newPage.setLastCacheKey(k);
          if (DEBUG_MEMORY_LEAKS && newPage.getPageKey() == 0) {
            LOGGER.debug("[CACHE-COMPUTE] Page 0 computed and caching: {} rev={} instance={} guardCount={}",
                newPage.getIndexType(), newPage.getRevision(), System.identityHashCode(newPage),
                newPage.getGuardCount());
          }
          // Replace the recorded charge before lifecycle mutation. After validation succeeds, the
          // remaining detach operations are fail-closed and cannot make compute retain a dead value.
          chargeWeight(k, newWeight, newNonFrame);
          if (existingValue != null) {
            clearSwizzleIfSame(k, existingValue, failures);
          }
          return newPage;
        }
        if (existingValue != null) {
          clearSwizzleIfSame(k, existingValue, failures);
          unchargeWeight(k, failures);
        }
        return null;
      });
      failures.throwIfPresent();
    } finally {
      lifecycleLock.readLock().unlock();
    }

    evictIfOverBudget();

    if (DEBUG_MEMORY_LEAKS && page != null && page.getPageKey() == 0) {
      V cached = map.get(key);
      boolean inCache = (cached == page);
      LOGGER.debug("[CACHE-VERIFY] Page 0 after compute: {} rev={} instance={} inCache={} cachedInstance={}",
          page.getIndexType(), page.getRevision(), System.identityHashCode(page), inCache, cached != null
              ? System.identityHashCode(cached)
              : "null");
    }

    return page;
  }

  @Override
  public V getAndGuard(PageReference key) {
    while (true) {
      final V existing = map.get(key);
      if (existing == null) {
        return null;
      }
      if (existing.acquireGuard()) {
        existing.markAccessed();
        return existing;
      }
      final DeferredRetirements failures = new DeferredRetirements();
      lifecycleLock.readLock().lock();
      try {
        map.compute(key, (k, current) -> {
          if (current != existing) {
            return current;
          }
          clearSwizzleIfSame(k, current, failures);
          unchargeWeight(k, failures);
          failures.deferRetire(current);
          return null;
        });
      } finally {
        lifecycleLock.readLock().unlock();
      }
      failures.retirePending();
      failures.throwIfPresent();
    }
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * The loader runs on the calling thread under the key's load lock, so a key is loaded by one thread
   * at a time and the others take what that thread published. It does not run inside the map: it may
   * allocate frames, and relieving a refused allocation evicts from this cache on the same thread
   * (MEM-202). A live mapping published by other means while the loader ran wins, and the loaded page
   * is retired unless it is that mapping.
   * </p>
   */
  @Override
  public V getOrLoadAndGuard(PageReference key, Function<PageReference, V> loader) {
    V existing = map.get(key);
    if (existing != null && existing.acquireGuard()) {
      existing.markAccessed();
      CACHE_HITS.increment();
      return existing;
    }

    final ReentrantLock loadLock = loadLocks[key.hashCode() & (LOAD_LOCKS - 1)];
    if (!loadLock.isHeldByCurrentThread()) {
      // One load per key at a time. Whoever waited here starts over under the lock: the load it
      // waited for may have published the page.
      loadLock.lock();
      try {
        return getOrLoadAndGuard(key, loader);
      } finally {
        loadLock.unlock();
      }
    }

    final GuardedLoadState<V> loadState = new GuardedLoadState<>();
    final DeferredRetirements failures = loadState;
    V page;
    loadState.loaded = loader.apply(key);
    lifecycleLock.readLock().lock();
    try {
      try {
        final BiFunction<PageReference, V, V> admit = (k, existingInCompute) -> {
          if (existingInCompute != loadState.observed) {
            loadState.retry = true;
            return existingInCompute;
          }
          if (loadState.observedGuarded) {
            CACHE_HITS.increment();
            existingInCompute.markAccessed();
            return existingInCompute;
          }
          CACHE_MISSES.increment();
          V loaded = loadState.loaded;
          loadState.loadedOffered = true;
          loadState.candidate = loaded;
          loadState.displaced = existingInCompute;
          long loadedWeight = 0L;
          long loadedNonFrame = 0L;
          if (loaded != null && !loaded.isClosed()) {
            // Admission must fail before the existing mapping is retired or uncharged.
            final long loadedHeap = heapBeyondMemorySize(loaded);
            loadedWeight = saturatedAdd(loaded.getActualMemorySize(), loadedHeap);
            loadedNonFrame = loadedHeap + nonFrameInsideMemorySize(loaded);
            loaded.markAccessed();
            if (!loadState.candidateGuarded) {
              failures.deferRetire(loaded);
              loaded = null;
            }
          }

          if (loaded == null || loaded.isClosed()) {
            if (existingInCompute != null) {
              failures.deferRetire(existingInCompute);
              clearSwizzleIfSame(k, existingInCompute, failures);
              unchargeWeight(k, failures);
            }
            return null;
          }

          // From this point until compute publishes its return, the candidate is still private and
          // this method owns its one guard. Export just enough identity-stamped state for an outer
          // CHM failure to restore the displaced mapping's charge without touching a racing successor.
          loaded.setLastCacheKey(k);
          chargeGuardedCandidate(k, loadedWeight, loadedNonFrame, loadState);
          return loaded;
        };
        do {
          loadState.retry = false;
          loadState.observed = map.get(key);
          loadState.observedGuarded = loadState.observed != null && loadState.observed.acquireGuard();
          if (!loadState.observedGuarded && !loadState.candidateGuarded && loadState.loaded != null) {
            loadState.candidate = loadState.loaded;
            loadState.candidateGuarded = loadState.loaded.acquireGuard();
          }
          try {
            page = map.compute(key, admit);
          } catch (final RuntimeException | Error failure) {
            if (loadState.observedGuarded) {
              try {
                loadState.observed.releaseGuard();
              } catch (final RuntimeException | Error releaseFailure) {
                addSuppressedSafely(failure, releaseFailure);
              }
            }
            throw failure;
          }
          if (loadState.retry) {
            if (loadState.observedGuarded) {
              loadState.observed.releaseGuard();
            }
            if (loadState.candidateGuarded) {
              loadState.candidateGuarded = false;
              loadState.candidate.releaseGuard();
            }
          }
        } while (loadState.retry);
      } catch (final RuntimeException | Error publicationFailure) {
        cleanupFailedGuardedLoad(key, loadState, publicationFailure);
        throw publicationFailure;
      }

      // A caller may offer the instance that someone else published meanwhile: that one is mapped.
      if (!loadState.loadedOffered && loadState.loaded != null && loadState.loaded != page) {
        failures.deferRetire(loadState.loaded);
      }
      failures.retirePending();

      if (failures.first != null) {
        if (page != null) {
          try {
            page.releaseGuard();
          } catch (final RuntimeException | Error guardReleaseFailure) {
            failures.retain(guardReleaseFailure);
          }
        }
        failures.throwIfPresent();
      }

      if (loadState.candidate != null && loadState.candidate == page) {
        try {
          finalizeDisplacedGuardedLoad(key, loadState);
        } catch (final RuntimeException | Error finalizationFailure) {
          try {
            page.releaseGuard();
          } catch (final RuntimeException | Error guardReleaseFailure) {
            addSuppressedSafely(finalizationFailure, guardReleaseFailure);
          }
          throw finalizationFailure;
        }
      }
    } finally {
      lifecycleLock.readLock().unlock();
    }
    try {
      evictIfOverBudget();
      return page;
    } catch (final RuntimeException | Error enforcementFailure) {
      if (page != null) {
        try {
          page.releaseGuard();
        } catch (final RuntimeException | Error guardReleaseFailure) {
          addSuppressedSafely(enforcementFailure, guardReleaseFailure);
        }
      }
      throw enforcementFailure;
    }
  }

  private static ReentrantLock[] newLoadLocks() {
    final ReentrantLock[] locks = new ReentrantLock[LOAD_LOCKS];
    for (int i = 0; i < locks.length; i++) {
      locks[i] = new ReentrantLock();
    }
    return locks;
  }

  /** Complete deferred old-page ownership transfer only after CHM published the guarded candidate. */
  private void finalizeDisplacedGuardedLoad(PageReference key, GuardedLoadState<V> state) {
    final V displaced = state.displaced;
    if (displaced != null && displaced != state.candidate) {
      final DeferredRetirements failures = new DeferredRetirements();
      clearSwizzleIfSame(key, displaced, failures);
      retireDetachedPage(displaced, failures);
      failures.throwIfPresent();
    }
  }

  /**
   * Preserve the exact publication failure while restoring charge and private candidate ownership.
   */
  private void cleanupFailedGuardedLoad(PageReference key, GuardedLoadState<V> state, Throwable primaryFailure) {
    final V candidate = state.candidate;
    if (candidate == null) {
      return;
    }

    // Normally a throwing compute leaves its old mapping untouched. Keep the identity check because
    // a cache/JDK implementation that published before surfacing a failure has already transferred
    // candidate ownership; in that case its charge stays and the displaced page still needs cleanup.
    final boolean candidatePublished = map.get(key) == candidate;
    if (candidatePublished) {
      try {
        finalizeDisplacedGuardedLoad(key, state);
      } catch (final RuntimeException | Error finalizationFailure) {
        addSuppressedSafely(primaryFailure, finalizationFailure);
      }
    } else {
      try {
        rollbackGuardedCandidateCharge(key, state);
      } catch (final RuntimeException | Error rollbackFailure) {
        addSuppressedSafely(primaryFailure, rollbackFailure);
      }
      try {
        candidate.retire();
      } catch (final RuntimeException | Error retirementFailure) {
        addSuppressedSafely(primaryFailure, retirementFailure);
      }
    }

    if (state.candidateGuarded) {
      try {
        candidate.releaseGuard();
      } catch (final RuntimeException | Error guardReleaseFailure) {
        addSuppressedSafely(primaryFailure, guardReleaseFailure);
      } finally {
        state.candidateGuarded = false;
      }
    }
  }

  @Override
  public void put(PageReference key, V value) {
    if (value == null) {
      throw new NullPointerException("Cannot cache null page");
    }

    // Validate before entering compute: a rejected candidate must not retire the existing winner.
    final long valueHeap = heapBeyondMemorySize(value);
    final long valueWeight = saturatedAdd(value.getActualMemorySize(), valueHeap);
    final long valueNonFrame = valueHeap + nonFrameInsideMemorySize(value);
    value.markAccessed();
    final DeferredRetirements failures = new DeferredRetirements();
    lifecycleLock.readLock().lock();
    try {
      map.compute(key, (k, existing) -> {
        // Record ownership under the same per-key lock as detachment. Otherwise a concurrent
        // removal can forget the key after we record it but before this mapping is published.
        value.setLastCacheKey(k);
        chargeWeight(k, valueWeight, valueNonFrame);
        if (existing != null && existing != value) {
          // Returning value transfers this key's cache ownership from existing to value. Any reader
          // that already guarded existing owns its deferred lifetime; without a guard there is no
          // remaining owner, so retire closes it immediately. This applies equally to record and HOT
          // leaves: a transaction that wants to retain a page must first removePage() and take
          // ownership, rather than leave one instance simultaneously owned by the TIL and cache.
          clearSwizzleIfSame(k, existing, failures);
          failures.deferRetire(existing);
        }
        return value;
      });
      failures.retirePending();
      failures.throwIfPresent();
    } finally {
      lifecycleLock.readLock().unlock();
    }

    evictIfOverBudget();
  }

  @Override
  public void putIfAbsent(PageReference key, V value) {
    if (value == null) {
      throw new NullPointerException("Cannot cache null page");
    }
    value.markAccessed();
    lifecycleLock.readLock().lock();
    try {
      map.compute(key, (k, existing) -> {
        if (existing != null) {
          if (DEBUG_MEMORY_LEAKS && value.getPageKey() == 0) {
            LOGGER.debug("[CACHE-SKIP] Page 0 NOT added (already exists): {} rev={} newInstance={} existingInstance={}",
                value.getIndexType(), value.getRevision(), System.identityHashCode(value),
                System.identityHashCode(existing));
          }
          return existing;
        }

        // Compute the potentially-throwing HOT admission weight before publishing any mapping or
        // accounting mutation. An existing winner bypasses this because value is never admitted.
        final long valueHeap = heapBeyondMemorySize(value);
        final long valueWeight = saturatedAdd(value.getActualMemorySize(), valueHeap);
        final long valueNonFrame = valueHeap + nonFrameInsideMemorySize(value);
        value.setLastCacheKey(k);
        if (DEBUG_MEMORY_LEAKS && value.getPageKey() == 0) {
          LOGGER.debug("[CACHE-ADD] Page 0 added to cache: {} rev={} instance={} guardCount={}", value.getIndexType(),
              value.getRevision(), System.identityHashCode(value), value.getGuardCount());
        }
        chargeWeight(k, valueWeight, valueNonFrame);
        return value;
      });
    } finally {
      lifecycleLock.readLock().unlock();
    }
    evictIfOverBudget();
  }

  @Override
  public void clear() {
    final RetirementFailures failures = new RetirementFailures();
    final List<CacheablePage> detached;
    lifecycleLock.writeLock().lock();
    evictionLock.lock();
    try {
      detached = new ArrayList<>(map.size());
      // The write and eviction locks exclude replacement. Detach the current owner of each key
      // under its compute lock, preserving the orphan handoff until physical retirement below.
      final BiFunction<PageReference, V, V> detach = (key, page) -> {
        page.markOrphaned();
        clearSwizzleIfSame(key, page, failures);
        unchargeWeight(key, failures);
        detached.add(page);
        return null;
      };
      for (final PageReference key : map.keySet()) {
        map.computeIfPresent(key, detach);
      }
      // A prior accounting failure may have left a charge without a mapping. Clear such diagnostics
      // only after every actual page owner has been retired.
      insertedWeights.clear();
      currentWeightBytes.set(0L);
      shard.clockHand = 0;
      clockHand = null;
    } finally {
      evictionLock.unlock();
      lifecycleLock.writeLock().unlock();
    }
    for (final CacheablePage page : detached) {
      retireDetachedPage(page, failures);
    }
    failures.throwIfPresent();
  }

  @Override
  public V removeAndGet(PageReference key) {
    // One compute: whatever is mapped when the entry goes is exactly what the caller is handed, so
    // a page cached by another thread between a get and a remove cannot slip out unowned.
    final V[] removed = (V[]) new CacheablePage[1];
    final RetirementFailures failures = new RetirementFailures();
    lifecycleLock.readLock().lock();
    try {
      map.compute(key, (k, page) -> {
        if (page != null) {
          removed[0] = page;
          unchargeWeight(k, failures);
          clearSwizzleIfSame(k, page, failures);
        }
        return null;
      });
      if (failures.first != null && removed[0] != null) {
        retireDetachedPage(removed[0], failures);
      }
      failures.throwIfPresent();
    } finally {
      lifecycleLock.readLock().unlock();
    }
    return removed[0];
  }

  @Override
  public void remove(PageReference key) {
    final RetirementFailures failures = new RetirementFailures();
    lifecycleLock.readLock().lock();
    try {
      map.compute(key, (k, page) -> {
        if (page != null) {
          unchargeWeight(k, failures);
          clearSwizzleIfSame(k, page, failures);
        }
        return null;
      });
      failures.throwIfPresent();
    } finally {
      lifecycleLock.readLock().unlock();
    }
  }

  /**
   * HOT leaves record their cache key; other page types may use the interface's no-op setter.
   */
  private static boolean recordsCacheKey(final CacheablePage page) {
    return page instanceof HOTLeafPage;
  }

  /**
   * Preallocated {@link ConcurrentHashMap#computeIfPresent} callback confirming one sighting without
   * disturbing the mapping; state is guarded by evictionLock.
   */
  private V confirmMappingWithoutCacheKey(PageReference reference, V current) {
    if (current == forgottenKeyExpected && current.lastCacheKey() == null) {
      forgottenKeyConfirmed = true;
    }
    return current;
  }

  /**
   * Whether a mapping still holds this exact page INSTANCE while the page records no cache key.
   *
   * <p>
   * Both halves are re-read under the mapping's own compute lock, because iteration alone cannot tell
   * the two states apart: a detach keeps its node linked and iterable until its compute returns, and
   * a concurrent re-admission records its key inside that same compute. Reading value and key
   * together under that lock resolves an in-flight detach to "already gone" and a fresh admission to
   * "legitimately owned". The mapping itself is preserved either way.
   * </p>
   */
  private boolean mapsPageWithoutItsCacheKey(final CacheablePage page) {
    forgottenKeyExpected = page;
    forgottenKeyConfirmed = false;
    try {
      for (final var entry : map.entrySet()) {
        if (entry.getValue() == page) {
          map.computeIfPresent(entry.getKey(), forgottenKeyConfirmation);
          if (forgottenKeyConfirmed) {
            return true;
          }
        }
      }
      return false;
    } finally {
      forgottenKeyExpected = null;
      forgottenKeyConfirmed = false;
    }
  }

  /**
   * Remove a page from the cache by reference identity, without closing it.
   *
   * <p>
   * Unlike {@link #remove(PageReference)} this matches on instance identity (HOT leaf and record
   * pages do not override {@code equals}) and does <em>not</em> release the page's off-heap memory —
   * the caller keeps ownership. Used so the transaction-intent log can take a dirty,
   * transaction-private page out of the shared cache, preventing the sweeper and pressure eviction
   * from reclaiming its slot before commit serializes it.
   * </p>
   */
  @Override
  public void removePage(V page) {
    if (page == null || map.isEmpty()) {
      return;
    }
    evictionLock.lock();
    try {
      // Fast path: the page remembers the reference it was last cached under. Verified by IDENTITY
      // before acting, so a stale remembered key simply falls through to the scan below.
      final PageReference remembered = page.lastCacheKey();
      if (remembered != null && removeMappingIfSameWhileLocked(remembered, page)) {
        return;
      }
      if (remembered == null && recordsCacheKey(page)) {
        // A HOT leaf is owned under at most one key. Admission records it before publication and
        // every detach forgets it, so no key means this leaf was never cached or already removed.
        // A stale key, or a page type that does not record keys, still needs the exact scan.
        // The invariant is checked, not assumed: leaving a mapped page behind here would let the
        // caller take a still-cached page private and the sweeper free its frame underneath.
        assert !mapsPageWithoutItsCacheKey(page) : "HOT leaf " + page.getPageKey()
            + " records no cache key yet is still mapped — its key was erased by another owner of the same instance";
        return;
      }
      for (final var entry : map.entrySet()) {
        if (entry.getValue() == page && removeMappingIfSameWhileLocked(entry.getKey(), page)) {
          return;
        }
      }
    } finally {
      evictionLock.unlock();
    }
  }

  /**
   * Whether this cache currently holds the given page INSTANCE.
   *
   * <p>
   * The inherited default is {@code asMap().containsValue(page)} — a linear scan of the whole cache.
   * That runs per orphaned page when a write transaction tears down its page containers, so a large
   * cache turned teardown into O(entries x containers).
   *
   * <p>
   * A page remembers the reference it was last cached under, which answers the question in O(1)
   * whenever it is still cached there — the overwhelmingly common case, since a container's HOT leaf
   * usually IS the cache's instance. Only a positive identity match is conclusive: a page re-cached
   * under a NEW reference (copy-on-write moves the root reference's key) remembers just the latest
   * one, so a mismatch has to fall back to the exact scan. Getting that backwards would free a page
   * the cache is still handing to readers.
   */
  @Override
  public boolean containsPage(V page) {
    if (page == null || map.isEmpty()) {
      return false;
    }
    final PageReference remembered = page.lastCacheKey();
    if (remembered != null && map.get(remembered) == page) {
      return true;
    }
    return map.containsValue(page);
  }

  @Override
  public java.util.Map<PageReference, V> getAll(Iterable<? extends PageReference> keys) {
    java.util.Map<PageReference, V> result = new java.util.HashMap<>();
    for (PageReference key : keys) {
      V page = get(key);
      if (page != null) {
        result.put(key, page);
      }
    }
    return result;
  }

  @Override
  public void putAll(java.util.Map<? extends PageReference, ? extends V> map) {
    for (java.util.Map.Entry<? extends PageReference, ? extends V> entry : map.entrySet()) {
      put(entry.getKey(), entry.getValue());
    }
  }

  @Override
  public void toSecondCache() {
    // No-op: we don't have a two-level cache structure
  }

  /**
   * Return the cache's live, weakly consistent observational view.
   *
   * <p>
   * All mutation operations, including mutations through collection views and {@link ConcurrentMap}
   * default methods, throw {@link UnsupportedOperationException}. Callers must use this cache's
   * mutation methods so lifecycle and weight ownership remain exact.
   * </p>
   */
  @Override
  public ConcurrentMap<PageReference, V> asMap() {
    return readOnlyMap;
  }

  @Override
  public void close() {
    clear();
  }


  /**
   * Get the number of shards (always 1 in simplified design).
   *
   * @return shard count (1)
   */
  public int getShardCount() {
    return 1;
  }

  /**
   * Get total number of cached pages.
   *
   * @return total page count
   */
  public long size() {
    return map.size();
  }

  /**
   * Keep the cache at or below its cap: evict unguarded pages in clock order until the weight above
   * the cap is gone (MEM-201: a cap is a maximum). A cache without a cap is left alone.
   *
   * <h2>Two modes of pressure</h2>
   *
   * <ul>
   * <li><b>Over the cap (&lt; 110% of it):</b> non-blocking {@code tryLock}; a recently used page
   * keeps its second chance. A put that finds another thread evicting leaves the excess to that
   * thread, which evicts down to the cap; excess that arrives as that thread finishes goes with the
   * next put or the next pass of the {@link ClockSweeper}.</li>
   * <li><b>Severe (&ge; 110% of the cap):</b> blocking {@code lock}, and the hot bit is ignored: at
   * high concurrency the bit gets re-set between visits, and eviction that waits for it never catches
   * up.</li>
   * </ul>
   *
   * <p>
   * Why the split: at 20 parallel readers, tryLock succeeds only intermittently and second-chance
   * logic leaves every page permanently hot during a scan. That starves the allocator budget and
   * surfaces as {@code OutOfMemoryError} in {@code MemorySegmentAllocator.allocate} 10+ seconds
   * later. Forcing a blocking eviction when we're significantly over the cap makes eviction keep up
   * with allocation pressure. Eviction continues from the clock hand, so a put pays for the pages it
   * displaces and not for a walk over the whole map.
   */
  private void evictIfOverBudget() {
    if (maxWeightBytes <= 0) {
      return;
    }

    final long currentWeight = currentWeightBytes.get();
    if (currentWeight <= maxWeightBytes) {
      return;
    }

    // 10% over-budget threshold matches the retry budget we allow the allocator
    // before it bubbles OOM — eviction must finish before that fires.
    final boolean severe = currentWeight > (maxWeightBytes + maxWeightBytes / 10);

    if (severe) {
      evictionLock.lock();
    } else if (!evictionLock.tryLock()) {
      return; // The thread holding the lock evicts down to the cap.
    }

    try {
      evictInClockOrder(Long.MAX_VALUE, maxWeightBytes, severe);

      // If we still exceed budget and diagnostics enabled, log a small sample of guarded pages.
      if (DEBUG_MEMORY_LEAKS && currentWeightBytes.get() > maxWeightBytes && LOGGER.isWarnEnabled()) {
        logGuardedPagesSample();
      }
    } finally {
      final Throwable failure = clockFailures.take();
      evictionLock.unlock();
      logEvictionRetirementFailure("evictIfOverBudget", failure);
    }
  }

  /**
   * Byte relief (MEM-202): evict unguarded pages in clock order until the allocator frames charged
   * for them cover {@code bytes}, whatever this cache's own cap — the allocator's frame budget is
   * shared by every frame cache, so a cache far below a cap of its own may still hold the frames a
   * refused request needs. What a page weighs beyond its frames — the heap a HOT leaf retains, the
   * chunks a record page still holds encoded — frees no frame and is not counted. Runs only on the
   * allocator's refusal path.
   *
   * @param bytes the bytes to free; the memory freed exceeds it by less than one page
   * @return the frame bytes charged for the evicted pages, the amount by which
   *         {@link #getCurrentFrameBytes()} fell; less than {@code bytes} only when the unguarded
   *         pages do not hold that much. Frames of a region table another cached page still retains
   *         are counted although this eviction released none of them (MEM-202's Gap/note)
   */
  public long evictBytesUnderPressure(final long bytes) {
    if (map.isEmpty()) {
      return 0L;
    }
    final long freed;
    evictionLock.lock();
    try {
      freed = evictInClockOrder(bytes, Long.MIN_VALUE, false);
    } finally {
      final Throwable failure = clockFailures.take();
      evictionLock.unlock();
      logEvictionRetirementFailure("evictBytesUnderPressure", failure);
    }
    return freed;
  }

  /**
   * Evict unguarded pages from the clock hand on, until the allocator frames charged for them cover
   * {@code bytes} or the cache weighs no more than {@code weightFloor}. The caller holds the eviction
   * lock on entry and exit. It checks page guards and hot bits under that lock, then releases it
   * after each detach to retire the page outside both the lock and the compute function.
   *
   * <p>
   * The hand stays where the previous eviction stopped, so successive evictions walk the whole cache
   * instead of emptying the same region again. A recently used page loses its hot bit on the hand's
   * first visit and is evicted on the next. When a whole revolution that honoured the hot bits did
   * not free enough, the next one ignores them: readers that keep pages hot must not starve the
   * request this eviction serves (MEM-108). The walk ends after a whole revolution that ignored the
   * hot bits, or that met nothing but guarded pages: a guarded page is never evicted.
   * </p>
   *
   * @param ignoreHotBits whether recently used pages are evicted from the first visit on
   * @return the allocator frames charged for the evicted pages
   */
  private long evictInClockOrder(final long bytes, final long weightFloor, final boolean ignoreHotBits) {
    clockIgnoresHotBits = ignoreHotBits;
    clockProgress = false;
    // Keys, not entries: an entry iterator allocates a snapshot entry for every step.
    Iterator<PageReference> hand = clockHand;
    boolean wholeRevolution = false;
    long freed = 0L;
    Throwable failure = null;
    try {
      while (freed < bytes && currentWeightBytes.get() > weightFloor) {
        if (hand == null || !hand.hasNext()) {
          if (wholeRevolution) {
            if (clockIgnoresHotBits || !clockProgress) {
              break;
            }
            clockIgnoresHotBits = true;
          }
          hand = map.keySet().iterator();
          wholeRevolution = true;
          clockProgress = false;
          if (!hand.hasNext()) {
            break;
          }
        }
        clockFreedBytes = 0L;
        map.compute(hand.next(), clockEvictionFunction);
        freed += clockFreedBytes;
        if (clockFailures.pendingEvicted != null) {
          final boolean progress = clockProgress;
          final boolean ignoresHotBits = clockIgnoresHotBits;
          clockHand = hand;
          failure = retainCleanupFailure(failure, retireEvictedOutsideLock());
          hand = clockHand;
          clockProgress = progress;
          clockIgnoresHotBits = ignoresHotBits;
        }
      }
    } finally {
      clockHand = hand;
      clockFailures.retain(failure);
    }
    return freed;
  }

  /** Preallocated {@link ConcurrentHashMap#compute} callback; state is guarded by evictionLock. */
  private V evictAtClockHand(final PageReference reference, final V page) {
    if (page == null || page.getGuardCount() > 0) {
      return page;
    }
    clockProgress = true;
    // Second chance: a recently used page gets one reprieve, as under the ClockSweeper.
    if (!clockIgnoresHotBits && page.isHot()) {
      page.clearHot();
      return page;
    }
    clockFreedBytes = detachAndUnchargeEvictedPage(reference, page, clockFailures);
    return null;
  }

  /**
   * Slot relief (MEM-103): evict one unguarded page holding a frame of size class {@code classIdx},
   * in this cache's clock order with its second-chance reprieve, so that one slot of that class is
   * recycled. Pages without a recyclable frame of the requested class are skipped; an eligible page
   * may also release secondary frames of other classes. A first pass may only clear the hot bits of
   * recently used candidates; the second then evicts one of them. Eviction holds the eviction lock
   * and evicts with one atomic {@code map.compute}, as {@link #evictBytesUnderPressure(long)} does.
   *
   * @return whether a page was evicted
   */
  // The first pass clears hot bits, so the second call can evict after the first returns false.
  @SuppressWarnings("IdentityBinaryExpression")
  public boolean evictOneFrameOfClass(final int classIdx) {
    final DeferredRetirements failures = new DeferredRetirements();
    final boolean evicted;
    evictionLock.lock();
    try {
      evicted = evictOneFrameOfClassPass(classIdx, failures) || evictOneFrameOfClassPass(classIdx, failures);
    } finally {
      evictionLock.unlock();
    }
    failures.retirePending();
    failures.logIfPresent("evictOneFrameOfClass");
    return evicted;
  }

  private boolean evictOneFrameOfClassPass(final int classIdx, final DeferredRetirements failures) {
    final boolean[] evicted = new boolean[1];
    final var iterator = map.entrySet().iterator();
    while (!evicted[0] && iterator.hasNext()) {
      map.compute(iterator.next().getKey(), (key, page) -> {
        if (page == null || page.getGuardCount() > 0 || !page.holdsFrameOfClass(classIdx)) {
          return page;
        }
        if (page.isHot()) {
          page.clearHot();
          return page;
        }
        detachAndUnchargeEvictedPage(key, page, failures);
        evicted[0] = true;
        return null;
      });
    }
    return evicted[0];
  }

  /**
   * Compact-image relief (MEM-304): evict one unguarded page holding a block of class
   * {@code classIndex} of the process allocator's compact-image pool, so that a refused lease of that
   * class finds the freed block. Runs only after the pool refused a lease.
   *
   * @return whether a page was evicted
   */
  public boolean evictOneCompactImageOfClass(final int classIndex) {
    return evictOneCompactImageOfClass(FrameSlotAllocator.getInstance().compactImages(), classIndex);
  }

  /**
   * {@link #evictOneCompactImageOfClass(int)} for the images of {@code pool}.
   *
   * <p>
   * It asks the pool for the next {@value #COMPACT_RELIEF_BLOCKS} blocks of the class instead of
   * walking this cache, so its cost follows neither the size of the cache nor that of the class. A
   * page used since the hand last passed is spared once; when nothing else among those blocks can go,
   * the first page spared goes after all, or a class whose images are all in use would refuse every
   * lease. It frees memory as every other eviction here does: detached under the eviction lock and
   * the mapping's own lock, closed after both are released, by its last guard if a reader still holds
   * one.
   * </p>
   */
  boolean evictOneCompactImageOfClass(final CompactImagePool pool, final int classIndex) {
    final int blocks = Math.min(pool.blocksOfClass(classIndex), COMPACT_RELIEF_BLOCKS);
    final CacheablePage evicted;
    final Throwable failure;
    evictionLock.lock();
    try {
      compactReliefClass = classIndex;
      compactReliefSpares = true;
      PageReference spared = null;
      for (int block = 0; block < blocks && clockFailures.pendingEvicted == null; block++) {
        final PageReference key = pool.nextCachedKeyOfClass(classIndex);
        if (key != null) {
          compactReliefSpared = false;
          map.computeIfPresent(key, compactReliefFunction);
          if (compactReliefSpared && spared == null) {
            spared = key;
          }
        }
      }
      if (spared != null && clockFailures.pendingEvicted == null) {
        compactReliefSpares = false;
        map.computeIfPresent(spared, compactReliefFunction);
      }
      evicted = clockFailures.pendingEvicted;
      clockFailures.pendingEvicted = null;
      failure = clockFailures.take();
    } finally {
      evictionLock.unlock();
    }
    logEvictionRetirementFailure("evictOneCompactImageOfClass", retireEvictedPage(evicted, failure));
    return evicted != null;
  }

  /**
   * Preallocated {@link ConcurrentHashMap#computeIfPresent} callback; state is guarded by
   * evictionLock.
   */
  private V evictCompactImage(final PageReference reference, final V page) {
    if (page.getGuardCount() > 0 || !page.holdsCompactImageBlockOfClass(compactReliefClass)) {
      return page;
    }
    if (compactReliefSpares && page.isHot()) {
      page.clearHot();
      compactReliefSpared = true;
      return page;
    }
    detachAndUnchargeEvictedPage(reference, page, clockFailures);
    return null;
  }

  private void logGuardedPagesSample() {
    int logged = 0;
    for (V page : map.values()) {
      if (page.getGuardCount() > 0) {
        LOGGER.warn("Guarded page prevents eviction: key={} type={} rev={} guards={} hot={}", page.getPageKey(),
            page.getIndexType(), page.getRevision(), page.getGuardCount(), page.isHot());
        if (++logged >= 5) {
          break;
        }
      }
    }
    if (logged == 0 && LOGGER.isDebugEnabled()) {
      LOGGER.debug("No guarded pages found, but cache over budget. CurrentWeight={} MaxWeight={}",
          currentWeightBytes.get(), maxWeightBytes);
    }
  }

  public String getDiagnostics() {
    long totalPages = 0;
    long totalMemory = 0;
    long hotPages = 0;

    for (V page : map.values()) {
      totalPages++;
      totalMemory += page.getActualMemorySize();
      if (page.isHot()) {
        hotPages++;
      }
    }

    return String.format("ShardedPageCache: pages=%d, hot=%d (%.1f%%), memory=%.2fMB", totalPages, hotPages,
        totalPages > 0
            ? (hotPages * 100.0 / totalPages)
            : 0,
        totalMemory / (1024.0 * 1024.0));
  }
}
