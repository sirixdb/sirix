package io.sirix.cache;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.cache.CompactImagePool.Relief;
import io.sirix.cache.HeapCacheBudget.Limit;
import io.sirix.cache.HeapCacheBudget.Pool;
import io.sirix.index.hot.cache.HOTFragmentCache;
import io.sirix.index.hot.cache.HOTLookupCache;
import io.sirix.index.hot.cache.HOTMiniPageCache;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.StoredOverflowPages;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import io.sirix.utils.ConfigurationProperties;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntSupplier;
import java.util.function.Predicate;

/**
 * Global buffer manager for SirixDB page caching.
 * <p>
 * This component manages all page caches for a database, providing:
 * <ul>
 * <li><b>Record page cache:</b> Full KeyValueLeafPages for data access</li>
 * <li><b>Fragment cache:</b> Page fragments for versioning reconstruction</li>
 * <li><b>Page cache:</b> Other page types (NamePage, RevisionRootPage, etc.)</li>
 * <li><b>Specialized caches:</b> RevisionRootPages, HOT lookups, Names, PathSummary</li>
 * </ul>
 * <p>
 * Frame caches reclaim on allocator pressure (MEM-201, MEM-202); only capped caches also have
 * background ClockSweeper threads. Both use second-chance eviction and skip guarded pages.
 * <p>
 * <b>Cache Architecture:</b>
 * <ul>
 * <li>ShardedPageCache for KeyValueLeafPages (direct eviction control)</li>
 * <li>Caffeine-based caches for other page types</li>
 * <li>Global ClockSweeper threads for background eviction of capped caches</li>
 * </ul>
 * <p>
 * <b>Thread Safety:</b> All caches are thread-safe and support concurrent access from multiple
 * transactions and ClockSweeper threads.
 *
 * @author Johannes Lichtenberger
 * @see ShardedPageCache
 * @see ClockSweeper
 */
public final class BufferManagerImpl implements BufferManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(BufferManagerImpl.class);

  /**
   * Pages that were still guarded when an invalidation sweep reached them.
   *
   * <p>
   * A destructive sweep is supposed to run when nothing of the swept scope is in use, so a non-zero
   * count means some caller invalidates while it is itself holding pages — the shape of bug that made
   * {@code createPageTransaction} truncate after constructing its writer. The sweep stays correct
   * either way (teardown defers to the holder's last release), so this is an anomaly signal rather
   * than an error, and it costs one already-loaded field read per swept page on a cold path.
   */
  private static final LongAdder GUARDED_PAGES_SWEPT = new LongAdder();

  /**
   * Smallest useful HOT fragment budget: 32 fragments, i.e. about 16 concurrently written leaves at
   * the default chain cap. Below this the cache thrashes instead of serving anything.
   */
  private static final long MIN_HOT_FRAGMENT_BUDGET_BYTES = 32L * HOTLeafPage.DEFAULT_SIZE;

  /** Legacy property for compact HOT images; bounded by their share of the heap envelope. */
  public static final String HOT_HEAP_CACHE_BYTES_PROPERTY = "sirix.hotHeapCache.maxBytes";

  /**
   * Memoized HOT point lookups to retain.
   *
   * <p>
   * The CEILING when no budget is available to derive one from — see
   * {@link #defaultHotLookupCacheEntries(long)}, which is what the constructor actually uses. A FULL
   * entry is the {@code long[]} ({@code MAX_CACHED_NODE_KEYS} x 8 = ~2 KB) plus the key's owned byte
   * copy plus two small objects, so 64K entries is ~150 MB if every slot holds a maximum-length
   * posting list. That is the worst case, not the expectation — posting lists near the bound are
   * rare, absent-key entries cost a shared empty array, and the table only fills where keys are
   * actually re-asked — but it is the number a bound has to be built from.
   * </p>
   */
  private static final int DEFAULT_HOT_LOOKUP_CACHE_ENTRIES = 1 << 16;

  /**
   * Worst-case retained bytes per admitted entry, for turning a byte budget into an entry count.
   *
   * <p>
   * {@code long[MAX_CACHED_NODE_KEYS]} (2064) + the {@code Entry} record (~24) + the
   * {@link io.sirix.index.hot.cache.HOTLookupKey} (~56) + its owned key copy (~256 for a maxed CAS
   * key). Deliberately the worst case: an average would size the table so that a workload of large
   * posting lists overshoots the budget, which is exactly the workload that most needs the bound to
   * hold.
   * </p>
   */
  private static final long HOT_LOOKUP_WORST_CASE_ENTRY_BYTES = 2400L;

  /**
   * Divisor of the former record-page share used to size heap lookup retention.
   *
   * <p>
   * A small fraction keeps point-lookup retention proportional to the allocator allowance. The
   * constructor additionally applies the disjoint heap-envelope share, so an entry-count override
   * cannot reserve heap already assigned to another cache.
   * </p>
   */
  private static final long HOT_LOOKUP_BUDGET_DIVISOR = 32L;

  /** Floor, so a tiny budget yields a cache that is still worth consulting rather than one slot. */
  private static final int MIN_HOT_LOOKUP_CACHE_ENTRIES = 1 << 10;

  /**
   * Entry count for {@code recordPageBudgetBytes}, bounded by the same pool as its siblings.
   *
   * @param recordPageBudgetBytes the HOT sizing allowance: half the allocator allowance for a
   *        database's manager, or the explicit record-page weight of a test or verification manager
   * @return the entry count to build the lookup cache with
   */
  private static int defaultHotLookupCacheEntries(final long recordPageBudgetBytes) {
    if (recordPageBudgetBytes <= 0) {
      return DEFAULT_HOT_LOOKUP_CACHE_ENTRIES;
    }
    final long affordable = recordPageBudgetBytes / HOT_LOOKUP_BUDGET_DIVISOR / HOT_LOOKUP_WORST_CASE_ENTRY_BYTES;
    final long bounded = Math.min(affordable, DEFAULT_HOT_LOOKUP_CACHE_ENTRIES);
    return (int) Math.max(bounded, MIN_HOT_LOOKUP_CACHE_ENTRIES);
  }

  /**
   * System property overriding {@link #DEFAULT_HOT_LOOKUP_CACHE_ENTRIES}.
   *
   * <p>
   * Operator-facing, because the right size depends on the read pattern rather than on the data: the
   * cache pays off only for keys asked about more than once within a revision, so a workload with no
   * key reuse wants it small and one serving repeated lookups wants it large. {@code 0} disables the
   * cache outright, which is also how a measurement isolates the MISS path — sizing it below the
   * working set is the only way to see what the memoization costs when it never hits.
   * </p>
   */
  public static final String HOT_LOOKUP_CACHE_ENTRIES_PROPERTY = "sirix.hotLookupCache.maxEntries";

  /**
   * @param recordPageBudgetBytes the record-page cache budget this instance was constructed with
   * @param configured the raw property value, read ONCE by the caller and passed in — reading it a
   *        second time for the startup log let a value that appeared or vanished between the two
   *        reads make the log report the wrong provenance for the size actually built
   * @return the entry count to build the lookup cache with
   */
  private static HotLookupSize hotLookupCacheEntries(final long recordPageBudgetBytes,
      final @Nullable String configured) {
    if (configured == null) {
      return new HotLookupSize(defaultHotLookupCacheEntries(recordPageBudgetBytes), false);
    }
    // Not final: javac treats a blank final assigned in the `try` as possibly-assigned on entry to
    // the `catch`, so the catch's assignment does not compile.
    int parsed;
    try {
      parsed = Integer.parseInt(configured.trim());
    } catch (final NumberFormatException e) {
      parsed = -1; // unusable, same as a negative value — one rejection rule, one message
    }
    // Negatives are NOT clamped silently to 0: 0 is the documented "disable" sentinel, so a typo'd
    // minus sign would turn the cache off and cost every lookup full price with nothing in the log.
    if (parsed < 0) {
      // The SAME default the no-property path takes, which is the whole point: falling back to the
      // raw DEFAULT_HOT_LOOKUP_CACHE_ENTRIES ceiling instead meant a single typo'd or negative value
      // built a 65536-slot table where setting nothing at all builds 4096 — 16x the on-heap
      // retention, past the very budget HOT_LOOKUP_BUDGET_DIVISOR exists to enforce — and announced
      // it as "the default", which it was not. An invalid override must land exactly where no
      // override lands.
      final int fallback = defaultHotLookupCacheEntries(recordPageBudgetBytes);
      LOGGER.warn("Ignoring invalid {}={} (expected an integer >= 0), using the default of {} entries",
          HOT_LOOKUP_CACHE_ENTRIES_PROPERTY, configured, fallback);
      return new HotLookupSize(fallback, false);
    }
    // A huge POSITIVE value is clamped too, and loudly. The rejection rule above only caught
    // negatives, so an extra zero on an otherwise sensible value sailed through: the constructor
    // clamps to MAX_SLOTS internally and silently, so the operator got a 16.7M-slot table — hundreds
    // of megabytes of references alone — while the startup line below dutifully reported the enormous
    // figure as if it had been honoured. Clamping HERE is what makes the discrepancy visible; the
    // ceiling itself is the constructor's, restated so the two cannot drift apart.
    if (parsed > HOTLookupCache.MAX_SLOTS) {
      LOGGER.warn("Clamping {}={} to the maximum of {} entries (~{} MB retained)", HOT_LOOKUP_CACHE_ENTRIES_PROPERTY,
          parsed, HOTLookupCache.MAX_SLOTS,
          (long) HOTLookupCache.MAX_SLOTS * HOT_LOOKUP_WORST_CASE_ENTRY_BYTES / (1024 * 1024));
      // fromProperty = false: the property did not decide the size, the ceiling did, and the log
      // line must not attribute the built table to a number that was overridden.
      return new HotLookupSize(HOTLookupCache.MAX_SLOTS, false);
    }
    return new HotLookupSize(parsed, true);
  }

  /**
   * The entry count to build the lookup cache with, and whether the property is what decided it.
   *
   * <p>
   * One value carrying both, rather than a second predicate re-deriving provenance from the raw
   * string, because the two drifted the moment they were separate: a rejected value logged "Ignoring
   * invalid …" and was then reported as "set by …" four lines later, and an over-large value was
   * clamped and still reported verbatim. Both times the startup line pointed an operator triaging a
   * mis-set override at the one number that was NOT in effect.
   * </p>
   *
   * @param entries the size the cache is built with
   * @param fromProperty whether the property both was set and survived validation unchanged, so the
   *        startup line may attribute the size to it
   */
  private record HotLookupSize(int entries, boolean fromProperty) {
  }

  // Use ShardedPageCache for KeyValueLeafPage caches (direct eviction control)
  private final ShardedPageCache<KeyValueLeafPage> recordPageCache;
  private final ShardedPageCache<KeyValueLeafPage> recordPageFragmentCache;

  // Budget-aware cache for HOTLeafPages with clock-sweep eviction.
  private final ShardedPageCache<HOTLeafPage> hotLeafPageCache;

  // Individual HOT leaf fragments, keyed by their own durable offset (see the interface javadoc for
  // why this cannot share hotLeafPageCache).
  private final HOTFragmentCache hotLeafFragmentCache;

  private static final int FRAME_CACHES = 4;
  /**
   * The caches that hold allocator frames and share the frame budget (MEM-201), in the order in which
   * caches equally far behind their share give (MEM-202): what is cheapest to read again first.
   */
  private final ShardedPageCache<?>[] frameCaches;
  /**
   * MEM-202: for every frame cache, the bytes it is behind (positive) or ahead of (negative) its
   * share of all bytes that byte relief has evicted. Preallocated: relief allocates nothing
   * (CONV-306).
   */
  private final AtomicLongArray reliefCarried = new AtomicLongArray(FRAME_CACHES);

  private final HOTMiniPageCache hotMiniPageCache;
  private final ProjectionBlobCache projectionBlobCache;

  // Keep Caffeine PageCache for mixed page types (NamePage, RevisionRootPage, etc.)
  private final PageCache pageCache;

  private final RevisionRootPageCache revisionRootPageCache;
  // Memoized HOT point-lookup answers. Sized independently of the page caches: entries are a key
  // plus a bounded long[], so this is kilobytes where the page caches are megabytes.
  private final HOTLookupCache hotLookupCache;
  private final NamesCache namesCache;
  private final PathSummaryCache pathSummaryCache;
  private final GlobalVerdictCache globalVerdictCache;
  private final SegmentVerdictCache segmentVerdictCache;
  private final GlobalDictionaryRecordCache globalDictionaryRecordCache;
  private final GlobalDictionaryWarmMarkerCache globalDictionaryWarmMarkers;

  // GLOBAL ClockSweeper threads (PostgreSQL bgwriter pattern)
  // Started when BufferManager is initialized, run until shutdown
  private final List<Thread> clockSweeperThreads;
  private final List<ClockSweeper> clockSweepers;
  private volatile boolean isShutdown = false;

  /**
   * The compact-image relief this manager registered, or {@code null} when it registered none. Its
   * {@link #close()} withdraws it again: the relief is the pool's only way back to a block (MEM-302),
   * so a closed manager's emptied compact half must not keep answering for it.
   */
  private final @Nullable Relief engineRelief;

  /**
   * Revision-root pages cached when {@link Databases#PROP_REVISION_ROOT_CACHE_ENTRIES} is not set.
   */
  public static final int DEFAULT_REVISION_ROOT_CACHE_ENTRIES = 20_000;

  /** Name entries cached; fixed. */
  public static final int NAMES_CACHE_ENTRIES = 500;

  /** Path summaries cached; fixed. */
  public static final int PATH_SUMMARY_CACHE_ENTRIES = 20;

  /**
   * The caps a test seam or the verification manager gives the frame-holding caches. The buffer
   * manager of a database has none (MEM-201): {@link #none(long)}. A non-positive cap is no cap: the
   * cache then shares the allocator's frame budget and shrinks only when the pressure listener asks.
   *
   * @param recordPages the cap of the record-page cache
   * @param recordFragments the cap of the record-fragment cache
   * @param hotSizingBytes the record-page budget the HOT allowance is a quarter of; it sizes the
   *        heap-only HOT caches, and the HOT leaf and native HOT fragment caps when {@code hotCapped}
   * @param hotCapped whether the HOT leaf and native HOT fragment caches are capped at their part of
   *        that allowance
   */
  private record FrameCacheCaps(long recordPages, long recordFragments, long hotSizingBytes, boolean hotCapped) {

    /** Explicit weights: every frame cache is capped, the HOT caches from the record-page weight. */
    static FrameCacheCaps explicit(final long recordPages, final long recordFragments) {
      return new FrameCacheCaps(recordPages, recordFragments, recordPages, true);
    }

    /** No frame cache has a cap; the heap-only HOT caches are sized from {@code hotSizingBytes}. */
    static FrameCacheCaps none(final long hotSizingBytes) {
      return new FrameCacheCaps(0L, 0L, hotSizingBytes, false);
    }

    /**
     * The caps of {@link #withTestCaps}: each of the two weights caps its cache when positive, and the
     * HOT caps derive from the record-page weight when, and only when, it is positive.
     */
    static FrameCacheCaps testSeam(final long recordPages, final long recordFragments,
        final long uncappedHotSizingBytes) {
      // A cache without a cap reports a maximum of 0, whatever non-positive weight asked for none.
      final long fragments = Math.max(0L, recordFragments);
      return recordPages > 0
          ? new FrameCacheCaps(recordPages, fragments, recordPages, true)
          : new FrameCacheCaps(0L, fragments, uncappedHotSizingBytes, false);
    }
  }

  /**
   * Refuses the cap properties of earlier versions (MEM-201). A cap that is set and ignored would let
   * an operator believe a cache is bounded.
   *
   * @throws IllegalArgumentException if {@link Databases#PROP_RECORD_PAGE_CACHE} or
   *         {@link Databases#PROP_RECORD_PAGE_FRAGMENT_CACHE} is set
   */
  private static void refuseRemovedCaps(final HeapCacheBudget.PropertyLookup properties) {
    refuseRemovedCap(properties, Databases.PROP_RECORD_PAGE_CACHE);
    refuseRemovedCap(properties, Databases.PROP_RECORD_PAGE_FRAGMENT_CACHE);
  }

  private static void refuseRemovedCap(final HeapCacheBudget.PropertyLookup properties, final String property) {
    if (properties.valueOf(property) != null) {
      throw new IllegalArgumentException(property + " is removed: the frame caches share one budget and none has a cap"
          + " of its own. Remove the property; " + DatabaseConfiguration.SEGMENT_ALLOCATION_SIZE_PROPERTY
          + " sizes the budget.");
    }
  }

  /**
   * Create a BufferManagerImpl with specified cache sizes.
   * <p>
   * A test seam (MEM-201): record cache sizes are in bytes and are caps, so that a test can force
   * eviction in a process whose allocator budget is fixed. Each frame-holding cache evicts on its own
   * above its weight. No configuration reaches this constructor. Metadata uses a legacy estimate of
   * 1,000 bytes per entry; the explicit entry-count property takes precedence (see
   * {@link PageCache}).
   *
   * @param maxPageCacheWeight estimated bytes for the count-based metadata cache (1,000 bytes per
   *        entry)
   * @param maxRecordPageCacheWeight maximum weight in bytes for the record page cache
   * @param maxRecordPageFragmentCacheWeight maximum weight in bytes for the record page fragment
   *        cache
   * @param maxRevisionRootPageCache maximum number of revision root pages to cache
   * @param maxNamesCacheSize maximum number of name entries to cache
   * @param maxPathSummaryCacheSize maximum number of path summary entries to cache
   */
  public BufferManagerImpl(long maxPageCacheWeight, long maxRecordPageCacheWeight,
      long maxRecordPageFragmentCacheWeight, int maxRevisionRootPageCache, int maxNamesCacheSize,
      int maxPathSummaryCacheSize) {
    this(maxPageCacheWeight, maxRecordPageCacheWeight, maxRecordPageFragmentCacheWeight, maxRevisionRootPageCache,
        maxNamesCacheSize, maxPathSummaryCacheSize, HeapCacheBudget.global());
  }

  /** Explicit policy seam for deterministic memory-budget tests. */
  public BufferManagerImpl(final long maxPageCacheWeight, final long maxRecordPageCacheWeight,
      final long maxRecordPageFragmentCacheWeight, final int maxRevisionRootPageCache, final int maxNamesCacheSize,
      final int maxPathSummaryCacheSize, final HeapCacheBudget heapBudget) {
    this(maxPageCacheWeight, FrameCacheCaps.explicit(maxRecordPageCacheWeight, maxRecordPageFragmentCacheWeight),
        maxRevisionRootPageCache, maxNamesCacheSize, maxPathSummaryCacheSize, heapBudget, true);
  }

  /**
   * A buffer manager whose frame-holding caches (record pages, record fragments, HOT leaves, native
   * HOT fragments) share the allocator's one frame budget (MEM-201): none has a cap, the allocator
   * bounds their joint frame use, and its pressure listener evicts from each in proportion to the
   * frame bytes it holds, up to what a refused request is short of (MEM-202).
   *
   * @param maxPageCacheWeight estimated bytes for the count-based metadata cache
   * @param allocatorBudgetBytes the allocator budget; the heap-only HOT caches (mini pages,
   *        projection blobs, lookups) are sized from half of it, the record-page share they were
   *        sized from before the frame caches lost their caps
   * @param maxRevisionRootPageCache maximum number of revision root pages to cache
   * @param properties answers for the removed cap properties, which are refused when set
   * @param heapBudget the retained-heap ceilings of the heap-only caches
   * @throws IllegalArgumentException if {@link Databases#PROP_RECORD_PAGE_CACHE} or
   *         {@link Databases#PROP_RECORD_PAGE_FRAGMENT_CACHE} is set
   */
  public BufferManagerImpl(final long maxPageCacheWeight, final long allocatorBudgetBytes,
      final int maxRevisionRootPageCache, final HeapCacheBudget.PropertyLookup properties,
      final HeapCacheBudget heapBudget) {
    this(maxPageCacheWeight, uncapped(properties, allocatorBudgetBytes), maxRevisionRootPageCache, NAMES_CACHE_ENTRIES,
        PATH_SUMMARY_CACHE_ENTRIES, heapBudget, true);
  }

  private static FrameCacheCaps uncapped(final HeapCacheBudget.PropertyLookup properties,
      final long allocatorBudgetBytes) {
    refuseRemovedCaps(properties);
    return FrameCacheCaps.none(allocatorBudgetBytes / 2);
  }

  /**
   * A test seam (MEM-201): the shared-budget manager with a cap on the record-page cache, on the
   * record-fragment cache or on both, so that a test can force eviction in a process whose allocator
   * budget is fixed. A positive record-page weight also caps the HOT caches, at a quarter of it. No
   * configuration reaches this factory.
   *
   * @param maxPageCacheWeight estimated bytes for the count-based metadata cache
   * @param allocatorBudgetBytes the allocator budget, which sizes the heap-only HOT caches while the
   *        record-page cache has no cap
   * @param maxRevisionRootPageCache maximum number of revision root pages to cache
   * @param recordPageCacheBytes the cap of the record-page cache; non-positive for none
   * @param recordPageFragmentCacheBytes the cap of the record-fragment cache; non-positive for none
   * @param heapBudget the retained-heap ceilings of the heap-only caches
   */
  public static BufferManagerImpl withTestCaps(final long maxPageCacheWeight, final long allocatorBudgetBytes,
      final int maxRevisionRootPageCache, final long recordPageCacheBytes, final long recordPageFragmentCacheBytes,
      final HeapCacheBudget heapBudget) {
    return new BufferManagerImpl(maxPageCacheWeight,
        FrameCacheCaps.testSeam(recordPageCacheBytes, recordPageFragmentCacheBytes, allocatorBudgetBytes / 2),
        maxRevisionRootPageCache, NAMES_CACHE_ENTRIES, PATH_SUMMARY_CACHE_ENTRIES, heapBudget, true);
  }

  /**
   * Policy seam for deterministic memory-budget tests: the shared-budget manager for a frame budget
   * of {@code frameBudgetBytes}, with the metadata caches at their defaults.
   */
  BufferManagerImpl(final long frameBudgetBytes, final HeapCacheBudget.PropertyLookup properties,
      final HeapCacheBudget heapBudget) {
    // At the default reserves the frame budget is 13/16 of the allocator budget.
    this(PageCache.DEFAULT_MAX_ENTRIES * PageCache.LEGACY_BYTES_PER_ENTRY, frameBudgetBytes / 13 * 16,
        DEFAULT_REVISION_ROOT_CACHE_ENTRIES, properties, heapBudget);
  }

  /**
   * Slot relief (MEM-103): one unguarded frame of {@code classIdx}, in tier order (combined record
   * pages, then HOT leaves, then fragments); only entries that can recycle that class qualify.
   */
  private void relieveSlotShortfall(final int classIdx) {
    if (recordPageCache.evictOneFrameOfClass(classIdx) || hotLeafPageCache.evictOneFrameOfClass(classIdx)
        || recordPageFragmentCache.evictOneFrameOfClass(classIdx)) {
      return;
    }
    hotLeafFragmentCache.nativeImages().evictOneFrameOfClass(classIdx);
  }

  /**
   * Byte relief (MEM-202): evict unguarded entries until the frames charged for them cover
   * {@code shortfall} rounded up to whole batches. What an entry reports can overstate what its
   * eviction released, by the frames of a region table another cached page still retains, and the
   * frame bytes a cache reports can understate what it holds, by the frames one of its pages took
   * after it was charged; MEM-202's Gap/note records both. No frame cache has priority: each gives in
   * proportion to the frame bytes it holds, and its own clock decides which entries.
   *
   * <p>
   * {@link #reliefCarried} holds, for every cache, how far it is behind its share of all bytes relief
   * has freed. Every round the cache furthest behind gives one entry, and every cache still asked is
   * charged its share of the entry's bytes. The balances therefore sum to zero: a cache whose share
   * of one call is below one entry gives an entry every so many calls. MEM-202 owns the proportional
   * bounds and their concurrency and rounding limitations. Of caches equally far behind, the first in
   * {@link #frameCaches} gives. A cache that gives nothing has only guarded entries left: it leaves
   * the call, the others give instead, and only they are charged for it, so no debt builds up for the
   * guarded cache.
   * </p>
   *
   * <p>
   * A round is a handful of counter reads and updates for every evicted entry, small beside the
   * eviction itself, so relief asks for an entry at a time instead of computing a larger request.
   * </p>
   */
  private void relieveByteShortfall(final long shortfall) {
    final long batch = FrameSlotAllocator.TRANSFER_BATCH_BYTES;
    final long rounded = (shortfall + batch - 1) / batch * batch;
    // Rounding a shortfall within a batch of Long.MAX_VALUE wraps: every unguarded entry goes then.
    long remaining = rounded < shortfall
        ? Long.MAX_VALUE
        : rounded;
    int asked = (1 << FRAME_CACHES) - 1;
    while (remaining > 0 && asked != 0) {
      int giver = 0;
      long behind = Long.MIN_VALUE;
      for (int rest = asked; rest != 0; rest &= rest - 1) {
        final int cache = Integer.numberOfTrailingZeros(rest);
        final long balance = reliefCarried.get(cache);
        if (balance > behind) {
          behind = balance;
          giver = cache;
        }
      }
      final int others = asked & ~(1 << giver);
      // An empty set of caches has nothing to share out: the maximum only keeps the division defined.
      final double held = Math.max(heldFrameBytes(asked), 1L);
      // One byte asks for one entry.
      final long freed = frameCaches[giver].evictBytesUnderPressure(1L);
      if (freed > 0) {
        remaining -= freed;
        reliefCarried.addAndGet(giver, -chargeShares(others, freed, held));
      } else {
        // The rest of the giver is guarded: it leaves the round and is charged nothing for what the
        // others give from here on. It was asked as soon as it was furthest behind, so what it still
        // owes is below one entry, and the next call asks it first again.
        asked = others;
      }
    }
  }

  /** The frame bytes held by the caches of {@code set}, a bit per index of {@link #frameCaches}. */
  private long heldFrameBytes(final int set) {
    long held = 0L;
    for (int rest = set; rest != 0; rest &= rest - 1) {
      held += frameCaches[Integer.numberOfTrailingZeros(rest)].getCurrentFrameBytes();
    }
    return held;
  }

  /**
   * Add to the balance of every cache of {@code set} its share of {@code bytes}, in proportion to the
   * frame bytes it holds out of {@code held}.
   *
   * @return the bytes charged, at most {@code bytes} in magnitude; the caller books the rest
   */
  private long chargeShares(final int set, final long bytes, final double held) {
    long charged = 0L;
    for (int rest = set; rest != 0; rest &= rest - 1) {
      final int cache = Integer.numberOfTrailingZeros(rest);
      // Floating point keeps bytes * held bytes from overflowing; a share is exact to well below one
      // entry.
      final long share = (long) (bytes * (frameCaches[cache].getCurrentFrameBytes() / held));
      reliefCarried.addAndGet(cache, share);
      charged += share;
    }
    return charged;
  }

  /**
   * Relieve a refused allocator request (MEM-103, MEM-202) and log what each tier freed (MEM-402).
   */
  private void relievePressure(final FrameSlotAllocator.ShortfallKind kind, final long amount,
      final int requestingClass) {
    // Relief is routine once the frame caches share one budget: no snapshot unless it is logged.
    final long[] before = LOGGER.isDebugEnabled()
        ? frameTierWeights()
        : null;
    if (kind == FrameSlotAllocator.ShortfallKind.SLOTS && requestingClass >= 0) {
      relieveSlotShortfall(requestingClass);
    } else {
      relieveByteShortfall(amount);
    }
    if (before != null) {
      logPressure(kind, amount, requestingClass, before);
    }
  }

  /** The frame-holding tiers' current weights, for the bytes each freed (MEM-402). */
  private long[] frameTierWeights() {
    return new long[] {recordPageCache.getCurrentWeightBytes(), recordPageFragmentCache.getCurrentWeightBytes(),
        hotLeafPageCache.getCurrentWeightBytes(), hotLeafFragmentCache.nativeImages().getCurrentWeightBytes()};
  }

  /**
   * The pressure log of MEM-402: the shortfall kind, its amount, the requesting frame class and the
   * bytes each frame tier freed since {@code before}. Called only while debug logging is on.
   */
  private void logPressure(final FrameSlotAllocator.ShortfallKind kind, final long amount, final int requestingClass,
      final long[] before) {
    final long[] after = frameTierWeights();
    // Held-vs-cap for every cache backed by the exhausted arena: the caches can be nowhere near a
    // cap of their own and still hold every frame, and nothing else reports the numbers side by side.
    LOGGER.debug(
        "Allocator pressure: held recordPage {}/{} B ({} entries), fragment {}/{} B, hotLeaf {}/{} B, "
            + "hotFragment {}/{} B",
        before[0], recordPageCache.getMaxWeightBytes(), recordPageCache.size(), before[1],
        recordPageFragmentCache.getMaxWeightBytes(), before[2], hotLeafPageCache.getMaxWeightBytes(), before[3],
        hotLeafFragmentCache.nativeImages().getMaxWeightBytes());
    LOGGER.debug(
        "Allocator pressure relieved: {} shortfall of {} for frame class {}; freed recordPage {} B, "
            + "fragment {} B, hotLeaf {} B, hotFragment {} B",
        kind, amount, requestingClass, before[0] - after[0], before[1] - after[1], before[2] - after[2],
        before[3] - after[3]);
  }

  /**
   * The private buffer manager of one verification pass. It is not the allocator's pressure listener,
   * so the pool cannot ask it for frames: its frame caches keep a fixed cap each (MEM-201).
   */
  public static BufferManagerImpl forVerification() {
    return new BufferManagerImpl(1 << 20, FrameCacheCaps.explicit(1 << 20, 1 << 20), 16, 16, 16,
        HeapCacheBudget.global(), false);
  }

  private BufferManagerImpl(final long maxPageCacheWeight, final FrameCacheCaps caps,
      final int maxRevisionRootPageCache, final int maxNamesCacheSize, final int maxPathSummaryCacheSize,
      final HeapCacheBudget heapBudget, final boolean registerPressureListener) {
    // Use simplified ShardedPageCache (single HashMap) for KeyValueLeafPage caches
    // ShardedPageCache uses long for maxWeightBytes - supports > 2GB caches
    recordPageCache = new ShardedPageCache<>(caps.recordPages());
    recordPageFragmentCache = new ShardedPageCache<>(caps.recordFragments());

    // Preserve heap-only HOT sizing from the former capped split (MEM-201). Only test seams and
    // verification still apply this split as caps on combined leaves and native fragments.
    // Compact fragments live in pool blocks; the pool reserves its slabs from the allocator budget,
    // up to the heap-derived HOT_IMAGES share, as its own account (MEM-301).
    //
    // The split is 3:1 in favour of the combined leaves, not even. Combined leaves back every HOT
    // read, and their working set is the whole live index; fragments back only the copy-on-write
    // carry-forward window, whose working set is bounded by the chain cap (revsToRestore - 1, so two
    // fragments per recently written leaf) and confined to leaves being written right now. An even
    // split would have halved read capacity to buy far more fragment capacity than the window can use.
    //
    // A quarter is floored at MIN_HOT_FRAGMENT_BUDGET_BYTES because HOTLeafPage weighs a flat
    // DEFAULT_SIZE regardless of fill: below roughly two fragments per concurrently written leaf the
    // cache cannot hold a single window, so every load misses AND takes the blocking eviction path,
    // which is strictly worse than the uncached read it replaced. The floor is itself capped at half
    // the HOT budget so a small test cap cannot starve the combined-leaf read cache. A non-positive
    // sizing allowance skips the floor and disables mini-page and blob retention below; a
    // non-positive frame-cache maximum means uncapped, not disabled.
    //
    // The two frame-holding HOT caches of a database's manager have no cap (MEM-201): the arithmetic
    // below then only sizes the heap-only caches, from the share they had before. It caps the two
    // only for a test seam's record-page weight and for the verification manager.
    final long hotLeafBudget = caps.hotSizingBytes() / 4;
    final long hotHeapBudget = heapBudget.bytes(Pool.HOT_IMAGES);
    if (CompactImagePool.effectiveShareBytes(hotHeapBudget) != hotHeapBudget) {
      final Limit hotImages = heapBudget.metrics().pools().get(Pool.HOT_IMAGES);
      LOGGER.warn(
          "Native compact HOT-leaf images are read through scratch without being retained: the compact-image share "
              + "of {} B is below the {} B slab unit the pool grows in, so it funds no block. That share is the "
              + "smaller of {}={} and the {} B heap-cache ceiling for HOT images, an unset request being no limit, "
              + "so retaining compact images needs both to permit one slab unit; the ceiling follows {} and the "
              + "heap size",
          hotHeapBudget, CompactImagePool.slabUnitBytes(), HOT_HEAP_CACHE_BYTES_PROPERTY,
          hotImages.configuredBytes() < 0
              ? "not set"
              : hotImages.configuredBytes() + " B",
          hotImages.ceilingBytes(), HeapCacheBudget.MAX_BYTES_PROPERTY);
    }
    final long hotFragmentBudget = hotLeafBudget <= 0
        ? hotLeafBudget
        : Math.min(hotLeafBudget / 2, Math.max(hotLeafBudget / 4, MIN_HOT_FRAGMENT_BUDGET_BYTES));
    // Reserve 1/16 of the existing complete-leaf share, capped by its heap share, for resolved slots.
    // This sizing does not reserve frames; frame caches share the allocator budget.
    final long combinedBudget = hotLeafBudget - hotFragmentBudget;
    final long miniAllowance = Math.min(hotHeapBudget, heapBudget.bytes(Pool.HOT_MINI_PAGES));
    final long miniBudget = combinedBudget <= 0
        ? 0
        : Math.min(combinedBudget / 16, miniAllowance);
    hotMiniPageCache = miniBudget == 0
        ? HOTMiniPageCache.disabled()
        : new HOTMiniPageCache(miniBudget);
    // Verified referenced payloads keep their own accounted copies; never swizzle side arrays
    // into native leaves. Reserve this share from the existing HOT allowance too.
    final long blobAllowance = Math.min(miniBudget / 2, heapBudget.bytes(Pool.PROJECTION_BLOBS));
    final long blobBudget = blobAllowance < 1024
        ? 0
        : blobAllowance;
    projectionBlobCache = blobBudget == 0
        ? ProjectionBlobCache.disabled()
        : new ProjectionBlobCache(blobBudget);
    hotLeafPageCache = new ShardedPageCache<>(caps.hotCapped()
        ? combinedBudget - miniBudget - blobBudget
        : 0L);
    hotLeafFragmentCache = new HOTFragmentCache(caps.hotCapped()
        ? hotFragmentBudget
        : 0L, hotHeapBudget);
    frameCaches = new ShardedPageCache<?>[] {recordPageFragmentCache, hotLeafFragmentCache.nativeImages(),
        recordPageCache, hotLeafPageCache};

    // PageCache uses Caffeine which internally uses long for weights
    pageCache = new PageCache(maxPageCacheWeight);

    // Register a pressure listener that evicts the frame caches on allocator exhaustion, on the
    // refused thread: uncapped frame caches have no background sweeper (MEM-201). A byte shortfall
    // evicts up to the rounded shortfall, from every frame cache in proportion to what it holds;
    // the allocator then moves the freed frames' budget to the requesting class (MEM-103). A slot
    // shortfall evicts one frame of the requesting class only. The heap-only caches hold no frame
    // and are left alone.
    if (registerPressureListener) {
      FrameSlotAllocator.setPressureListener(this::relievePressure);
      // A compact-image lease the pool refuses evicts one compact image of the requested block class
      // from this cache's compact half, the owner of the pool's images (MEM-301). A disabled compact
      // half owns none, so it never becomes the pool's relief.
      if (hotLeafFragmentCache.compactEnabled()) {
        engineRelief = hotLeafFragmentCache.compactImages()::evictOneCompactImageOfClass;
        CompactImagePool.setEngineRelief(engineRelief);
      } else {
        engineRelief = null;
      }
    } else {
      engineRelief = null;
    }

    revisionRootPageCache = new RevisionRootPageCache(maxRevisionRootPageCache);
    final String configuredHotLookupEntries = System.getProperty(HOT_LOOKUP_CACHE_ENTRIES_PROPERTY);
    final HotLookupSize requestedHotLookup = hotLookupCacheEntries(caps.hotSizingBytes(), configuredHotLookupEntries);
    final long affordableHotLookups = heapBudget.bytes(Pool.HOT_LOOKUPS) / HOT_LOOKUP_WORST_CASE_ENTRY_BYTES;
    final int boundedHotLookups = (int) Math.min(requestedHotLookup.entries(), affordableHotLookups);
    // HOTLookupCache rounds a positive capacity below its eight-way associativity UP to eight.
    final int hotLookupEntries = boundedHotLookups < 8
        ? 0
        : boundedHotLookups;
    final HotLookupSize hotLookupSize = new HotLookupSize(hotLookupEntries,
        requestedHotLookup.fromProperty() && hotLookupEntries == requestedHotLookup.entries());
    hotLookupCache = hotLookupEntries == 0
        ? HOTLookupCache.disabled()
        : new HOTLookupCache(hotLookupEntries);
    namesCache = new NamesCache(maxNamesCacheSize);
    pathSummaryCache = new PathSummaryCache(maxPathSummaryCacheSize);
    globalVerdictCache = new GlobalVerdictCache(heapBudget.bytes(Pool.GLOBAL_VERDICTS));
    segmentVerdictCache = new SegmentVerdictCache(heapBudget.bytes(Pool.SEGMENT_VERDICTS));
    globalDictionaryRecordCache = new GlobalDictionaryRecordCache(heapBudget.bytes(Pool.DICTIONARY_RECORDS));
    globalDictionaryWarmMarkers = new GlobalDictionaryWarmMarkerCache();

    // Initialize ClockSweeper threads (GLOBAL, like PostgreSQL bgwriter)
    this.clockSweeperThreads = new ArrayList<>();
    this.clockSweepers = new ArrayList<>();

    LOGGER.info("Heap cache allocation: {}", heapBudget.metrics());
    LOGGER.info("BufferManagerImpl initialized with large cache support:");
    // MEM-201: a frame cache without a cap of its own, 0, shares the allocator's frame budget.
    LOGGER.info(
        "  - Frame cache caps in bytes (0: none): RecordPageCache {}, RecordPageFragmentCache {}, "
            + "HOTLeafPageCache {}, native HOTLeafFragmentCache {}",
        recordPageCache.getMaxWeightBytes(), recordPageFragmentCache.getMaxWeightBytes(),
        hotLeafPageCache.getMaxWeightBytes(), hotLeafFragmentCache.nativeImages().getMaxWeightBytes());
    LOGGER.info("  - PageCache: {} entries", pageCache.maxEntries());
    // Reported alongside its siblings, in the same units they are budgeted in. Without this the one
    // cache an operator can size by system property was also the only one whose effective size never
    // appeared anywhere, so a mis-set (or ignored) override was invisible during triage.
    //
    // The figure is capacity(), the table that was BUILT, not the entry count that was requested:
    // the constructor rounds down to a power-of-two set count, so with the shipped default the two
    // differ by nearly half (6990 requested, 4096 built) — and a log line whose whole purpose is to
    // show the effective size must not print the number the cache ignored.
    final int hotLookupSlots = hotLookupCache.capacity();
    LOGGER.info("  - HOTLookupCache: {} entries, up to ~{} MB retained{}", hotLookupSlots,
        hotLookupSlots * HOT_LOOKUP_WORST_CASE_ENTRY_BYTES / (1024 * 1024), hotLookupSize.fromProperty()
            ? " (set by " + HOT_LOOKUP_CACHE_ENTRIES_PROPERTY + "=" + configuredHotLookupEntries + ')'
            : " (bounded by record-page and heap-envelope shares)");
  }

  @Override
  public Cache<PageReference, Page> getPageCache() {
    return pageCache;
  }

  @Override
  public Cache<PageReference, KeyValueLeafPage> getRecordPageCache() {
    return recordPageCache;
  }

  @Override
  public Cache<PageReference, KeyValueLeafPage> getRecordPageFragmentCache() {
    return recordPageFragmentCache;
  }

  @Override
  public Cache<RevisionRootPageCacheKey, RevisionRootPage> getRevisionRootPageCache() {
    return revisionRootPageCache;
  }

  @Override
  public HOTLookupCache getHOTLookupCache() {
    return hotLookupCache;
  }

  @Override
  public NamesCache getNamesCache() {
    return namesCache;
  }

  @Override
  public GlobalVerdictCache getGlobalVerdictCache() {
    return globalVerdictCache;
  }

  @Override
  public SegmentVerdictCache getSegmentVerdictCache() {
    return segmentVerdictCache;
  }

  @Override
  public GlobalDictionaryRecordCache getGlobalDictionaryRecordCache() {
    return globalDictionaryRecordCache;
  }

  @Override
  public GlobalDictionaryWarmMarkerCache getGlobalDictionaryWarmMarkers() {
    return globalDictionaryWarmMarkers;
  }

  /**
   * Drops the state of this resource that is keyed by its ids and a revision number instead of a
   * page: names, path summaries, verdicts, decoded dictionary records and warm markers.
   *
   * <p>
   * A truncation lets later commits reuse the number of a removed revision (TXN-404), and a resource
   * can be recreated with the same ids; either would otherwise be served its predecessor's answers.
   * The marker is the worst of them: surviving alone it reports "already warm" over caches that were
   * just swept, and the warmer never runs again for that resource.
   * </p>
   */
  private void clearRevisionStateForResource(final long databaseId, final long resourceId) {
    namesCache.removeIf(key -> key.databaseId() == databaseId && key.resourceId() == resourceId);
    pathSummaryCache.removeIf(key -> key.databaseId() == databaseId && key.resourceId() == resourceId);
    globalVerdictCache.asMap()
                      .keySet()
                      .removeIf(key -> key.databaseId() == databaseId && key.resourceId() == resourceId);
    segmentVerdictCache.asMap()
                       .keySet()
                       .removeIf(key -> key.databaseId() == databaseId && key.resourceId() == resourceId);
    globalDictionaryRecordCache.asMap()
                               .keySet()
                               .removeIf(key -> key.databaseId() == databaseId && key.resourceId() == resourceId);
    globalDictionaryWarmMarkers.asMap()
                               .keySet()
                               .removeIf(key -> key.databaseId() == databaseId && key.resourceId() == resourceId);
  }

  /** {@link #clearRevisionStateForResource} for every resource of a database. */
  private void clearRevisionStateForDatabase(final long databaseId) {
    namesCache.removeIf(key -> key.databaseId() == databaseId);
    pathSummaryCache.removeIf(key -> key.databaseId() == databaseId);
    globalVerdictCache.asMap().keySet().removeIf(key -> key.databaseId() == databaseId);
    segmentVerdictCache.asMap().keySet().removeIf(key -> key.databaseId() == databaseId);
    globalDictionaryRecordCache.asMap().keySet().removeIf(key -> key.databaseId() == databaseId);
    globalDictionaryWarmMarkers.asMap().keySet().removeIf(key -> key.databaseId() == databaseId);
  }

  @Override
  public Cache<PathSummaryCacheKey, PathSummaryData> getPathSummaryCache() {
    return pathSummaryCache;
  }

  /**
   * Start global ClockSweeper threads for this BufferManager. Called once when first database opens.
   * ClockSweepers run until BufferManager shutdown. This follows PostgreSQL bgwriter pattern -
   * background threads run independently of sessions.
   *
   * <p>
   * Only a cache with a cap gets one (MEM-201): a sweep reclaims below a cap, so a cache without one
   * has nothing for a sweeper to defend and is reclaimed by the proportional relief of a refused
   * allocation alone (MEM-202). In a database's buffer manager that leaves the heap-only
   * compact-image and mini-page caches with a sweeper, and a cap the test seam of
   * {@code Databases.reinitializeBufferManagerForTesting} sets keeps one too.
   * </p>
   *
   * <p>
   * Nothing calls this on the verification manager ({@link #forVerification()}) or on a manager built
   * through the explicit-weight constructor: those run without a sweeper and hold their caps where
   * the cache itself enforces them, on every put and every load.
   * </p>
   *
   * @param globalEpochTracker the global epoch tracker for MVCC-aware eviction
   */
  public synchronized void startClockSweepers(RevisionEpochTracker globalEpochTracker) {
    if (!clockSweepers.isEmpty()) {
      // Already started
      return;
    }

    final int sweepIntervalMs = 100; // Sweep every 100ms

    // GLOBAL sweepers: one per capped cache, handling all databases/resources.
    startClockSweeperOfCappedCache(recordPageCache, "ClockSweeper-RecordPage-GLOBAL", "RecordPageCache",
        globalEpochTracker, sweepIntervalMs);
    startClockSweeperOfCappedCache(recordPageFragmentCache, "ClockSweeper-FragmentPage-GLOBAL",
        "RecordPageFragmentCache", globalEpochTracker, sweepIntervalMs);
    startClockSweeperOfCappedCache(hotLeafPageCache, "ClockSweeper-HOTLeafPage-GLOBAL", "HOTLeafPageCache",
        globalEpochTracker, sweepIntervalMs);
    startClockSweeperOfCappedCache(hotLeafFragmentCache.nativeImages(), "ClockSweeper-HOTLeafFragment-GLOBAL",
        "HOTLeafFragmentCache", globalEpochTracker, sweepIntervalMs);
    startClockSweeperOfCappedCache(hotLeafFragmentCache.compactImages(), "ClockSweeper-HOTLeafFragmentHeap-GLOBAL",
        "the compact HOTLeafFragmentCache half", globalEpochTracker, sweepIntervalMs);
    startClockSweeperOfCappedCache(hotMiniPageCache.pages(), "ClockSweeper-HOTMiniPage-GLOBAL", "HOTMiniPageCache",
        globalEpochTracker, sweepIntervalMs);
  }

  /**
   * Start one daemon sweeper for {@code cache}, unless it has no cap to defend or does not exist (a
   * disabled heap-only cache). See {@link #startClockSweepers}.
   */
  private void startClockSweeperOfCappedCache(final ShardedPageCache<?> cache, final String threadName,
      final String description, final RevisionEpochTracker globalEpochTracker, final int sweepIntervalMs) {
    if (cache == null || cache.getMaxWeightBytes() <= 0) {
      return;
    }

    final ClockSweeper sweeper =
        new ClockSweeper(cache.getShard(new PageReference()), cache, globalEpochTracker, sweepIntervalMs, 0, 0, 0);
    final Thread thread = new Thread(sweeper, threadName);
    thread.setDaemon(true);
    thread.start();
    clockSweepers.add(sweeper);
    clockSweeperThreads.add(thread);
    LOGGER.info("Started GLOBAL ClockSweeper thread for {}", description);
  }

  /**
   * The names of the threads {@link #startClockSweepers} started, one per capped cache (MEM-201).
   * Observability: a thread dump names them the same way.
   */
  synchronized List<String> clockSweeperThreadNames() {
    final List<String> names = new ArrayList<>(clockSweeperThreads.size());
    for (final Thread thread : clockSweeperThreads) {
      names.add(thread.getName());
    }
    return names;
  }

  /**
   * Stop all global ClockSweeper threads. Called when BufferManager is shut down (last database
   * closes) or when clearing all caches.
   */
  public synchronized void stopClockSweepers() {
    for (ClockSweeper sweeper : clockSweepers) {
      sweeper.stop();
    }

    for (Thread thread : clockSweeperThreads) {
      thread.interrupt();
    }

    // Wait for threads to finish (with timeout)
    for (Thread thread : clockSweeperThreads) {
      try {
        thread.join(1000); // Wait max 1 second
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    LOGGER.info("Stopped {} GLOBAL ClockSweeper threads", clockSweeperThreads.size());

    clockSweepers.clear();
    clockSweeperThreads.clear();
  }

  @Override
  public void close() {
    if (!isShutdown) {
      // Withdraw the compact-image relief before the compact half it evicts from is torn down. Only
      // this manager's own relief: a newer manager has taken over and keeps answering for the pool.
      if (engineRelief != null && CompactImagePool.engineRelief() == engineRelief) {
        CompactImagePool.setEngineRelief(null);
      }
      stopClockSweepers();
      // Release the buffers. Without this, closing a manager only stopped its sweeper threads and
      // left every cached page alive: the caches went unreachable along with the manager, and their
      // off-heap frames were never freed — no cache to evict them from and no owner to close them.
      // It is why a run that replaces the global manager (reinitializeBufferManagerForTesting) ended
      // with dozens of unguarded, uncached, unclosed pages in the -Dsirix.debug.memory.leaks census.
      // Sweepers are stopped first so none is mid-eviction while the maps are torn down.
      try {
        clearAllCaches();
      } finally {
        isShutdown = true;
      }
    }
  }

  /**
   * Clears all caches, closing all cached pages.
   * <p>
   * This is typically called during database shutdown. ClockSweeper threads continue running (they
   * handle future evictions as new pages are loaded).
   */
  @Override
  // Retain Error until independent cleanup/worker fencing is complete, then propagate it.
  @SuppressWarnings("java:S1181")
  public void clearAllCaches() {
    StoredOverflowPages.GLOBAL.clear(Constants.NULL_ID_LONG, Constants.NULL_ID_LONG);
    Throwable failure = null;
    try {
      pageCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      recordPageCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      recordPageFragmentCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      revisionRootPageCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      namesCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      globalVerdictCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      segmentVerdictCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      globalDictionaryRecordCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      globalDictionaryWarmMarkers.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      pathSummaryCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      hotLeafPageCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      hotLeafFragmentCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      hotMiniPageCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      projectionBlobCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      hotLookupCache.clear();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
  }

  @Override
  public Cache<PageReference, HOTLeafPage> getHOTLeafPageCache() {
    return hotLeafPageCache;
  }

  @Override
  public Cache<PageReference, HOTLeafPage> getHOTLeafFragmentCache() {
    return hotLeafFragmentCache;
  }

  @Override
  public ProjectionBlobCache getProjectionBlobCache() {
    return projectionBlobCache;
  }

  @Override
  public HOTMiniPageCache getHOTMiniPageCache() {
    return hotMiniPageCache;
  }

  // ===== Metrics accessors =====
  // Exposed so SirixMetricsRegistry can publish per-cache size gauges without
  // pulling Micrometer into sirix-core. Read-only views; safe to poll at scrape
  // cadence from any thread.

  public long getHOTMiniPageCacheCurrentWeightBytes() {
    return hotMiniPageCache.getCurrentWeightBytes();
  }

  public long getHOTMiniPageCacheMaxWeightBytes() {
    return hotMiniPageCache.getMaxWeightBytes();
  }

  /** Pages found still guarded by an invalidation sweep; see {@link #GUARDED_PAGES_SWEPT}. */
  public static long getGuardedPagesSweptCount() {
    return GUARDED_PAGES_SWEPT.sum();
  }

  /** Current weight (bytes) held by the record-page cache. */
  public long getRecordPageCacheCurrentWeightBytes() {
    return recordPageCache.getCurrentWeightBytes();
  }

  /** Configured max weight (bytes) of the record-page cache. */
  public long getRecordPageCacheMaxWeightBytes() {
    return recordPageCache.getMaxWeightBytes();
  }

  /** Current weight (bytes) held by the record-page-fragment cache. */
  public long getRecordPageFragmentCacheCurrentWeightBytes() {
    return recordPageFragmentCache.getCurrentWeightBytes();
  }

  /** Configured max weight (bytes) of the record-page-fragment cache. */
  public long getRecordPageFragmentCacheMaxWeightBytes() {
    return recordPageFragmentCache.getMaxWeightBytes();
  }

  /** Current weight (bytes) held by the HOT-leaf cache. */
  public long getHOTLeafPageCacheCurrentWeightBytes() {
    return hotLeafPageCache.getCurrentWeightBytes();
  }

  /** Configured max weight (bytes) of the HOT-leaf cache. */
  public long getHOTLeafPageCacheMaxWeightBytes() {
    return hotLeafPageCache.getMaxWeightBytes();
  }

  /** Current weight (bytes) held by the HOT-leaf-fragment cache. */
  public long getHOTLeafFragmentCacheCurrentWeightBytes() {
    return hotLeafFragmentCache.getCurrentWeightBytes();
  }

  /** Configured max weight (bytes) of the HOT-leaf-fragment cache, both residencies together. */
  public long getHOTLeafFragmentCacheMaxWeightBytes() {
    return hotLeafFragmentCache.getMaxWeightBytes();
  }

  /** Current weight (bytes) held by the fragment cache's allocator-frame images. */
  public long getNativeHOTLeafFragmentCacheCurrentWeightBytes() {
    return hotLeafFragmentCache.nativeImages().getCurrentWeightBytes();
  }

  /** Current weight (bytes) held by the fragment cache's compact decoded images. */
  public long getHeapHOTLeafFragmentCacheCurrentWeightBytes() {
    return hotLeafFragmentCache.compactImages().getCurrentWeightBytes();
  }

  /** Off-heap budget of the fragment cache's allocator-frame images, unaffected by the heap cap. */
  public long getNativeHOTLeafFragmentCacheMaxWeightBytes() {
    return hotLeafFragmentCache.nativeImages().getMaxWeightBytes();
  }

  /** Budget of the fragment cache's compact decoded images. */
  public long getHeapHOTLeafFragmentCacheMaxWeightBytes() {
    return hotLeafFragmentCache.compactImages().getMaxWeightBytes();
  }

  @Override
  public void clearCachesForDatabase(long databaseId) {
    StoredOverflowPages.GLOBAL.clear(databaseId, Constants.NULL_ID_LONG);
    clearRevisionStateForDatabase(databaseId);
    // try/catch/finally around the WHOLE body, not just around the HOT page sweep. The body's
    // exception is CAPTURED rather than left to propagate on its own, because a bare finally that
    // itself throws discards it outright — not even as a suppressed cause — and the body's failure is
    // the one an operator needs. It is rethrown below with the sweep's failure attached. The memoized
    // answers
    // are derived from these pages, and the loops above retire live off-heap frames and build
    // unbounded key lists — any of which can throw. When one did, this method unwound before the
    // memoized answers were ever swept, and truncateTo went on to re-issue the very revision numbers
    // those answers are keyed by: every later lookup at those revisions was served from discarded
    // history, permanently. The page sweep failing is bad; the page sweep failing SILENTLY while the
    // answers derived from it survive is unrecoverable, so the second sweep must not depend on the
    // first one finishing. clearAllCaches has had this guarantee all along.
    // CRITICAL FIX: Remove all pages belonging to this database from global caches
    // This prevents cache pollution when database is removed and recreated with same ID
    // THREAD-SAFE: Collect keys first, then remove atomically to avoid concurrent modification
    // Declared OUTSIDE the try so the finally below can report what was actually removed before a
    // failure, rather than losing the tally with the frame.
    int removedFromRecordCache = 0;
    int removedFromFragmentCache = 0;
    int removedFromPageCache = 0;
    int removedFromRevisionCache = 0;

    // Holds the body's failure so the finally can attach the sweep's to it instead of replacing it.
    Throwable fromBody = null;

    try {

      // Clear RecordPageCache - unmap, then retire
      var recordKeysToRemove = new ArrayList<PageReference>();
      for (var entry : recordPageCache.asMap().entrySet()) {
        if (entry.getKey().getDatabaseId() == databaseId) {
          recordKeysToRemove.add(entry.getKey());
        }
      }
      for (var key : recordKeysToRemove) {
        // One step, so that what is retired is what was unmapped; see clearHotPageCache.
        KeyValueLeafPage page = recordPageCache.removeAndGet(key);
        if (page != null && !page.isClosed()) {
          // Teardown/destructive-admin path. NEVER force-release guards this thread does not own:
          // the sweep is database-scoped while the truncation that triggers it is resource-scoped, so
          // a live transaction on a sibling resource can be holding a guard on a page whose bytes were
          // never truncated — draining frees the frame under it. markOrphaned() + close() is the
          // guard-aware protocol TransactionIntentLog.closePage already uses: close() alone SKIPS a
          // guarded page without arranging any teardown, while the orphan bit makes the holder's last
          // releaseGuard() free the slot.
          if (page.getGuardCount() > 0) {
            GUARDED_PAGES_SWEPT.increment();
          }
          page.retire();
        }
        removedFromRecordCache++;
      }

      // Clear RecordPageFragmentCache - unmap, then retire
      var fragmentKeysToRemove = new ArrayList<PageReference>();
      for (var entry : recordPageFragmentCache.asMap().entrySet()) {
        if (entry.getKey().getDatabaseId() == databaseId) {
          fragmentKeysToRemove.add(entry.getKey());
        }
      }
      for (var key : fragmentKeysToRemove) {
        // One step, so that what is retired is what was unmapped; see clearHotPageCache.
        KeyValueLeafPage page = recordPageFragmentCache.removeAndGet(key);
        if (page != null && !page.isClosed()) {
          // See above: unmap, never drain a guard this thread does not own.
          if (page.getGuardCount() > 0) {
            GUARDED_PAGES_SWEPT.increment();
          }
          page.retire();
        }
        removedFromFragmentCache++;
      }

      // Clear PageCache
      var pageKeysToRemove = new ArrayList<PageReference>();
      for (var entry : pageCache.asMap().entrySet()) {
        if (entry.getKey().getDatabaseId() == databaseId) {
          pageKeysToRemove.add(entry.getKey());
        }
      }
      for (var key : pageKeysToRemove) {
        pageCache.remove(key); // Cache.remove() is thread-safe
        removedFromPageCache++;
      }

      // Clear RevisionRootPageCache
      var revisionKeysToRemove = new ArrayList<RevisionRootPageCacheKey>();
      for (var entry : revisionRootPageCache.asMap().entrySet()) {
        if (entry.getKey().databaseId() == databaseId) { // Record field access
          revisionKeysToRemove.add(entry.getKey());
        }
      }
      for (var key : revisionKeysToRemove) {
        revisionRootPageCache.remove(key); // Thread-safe
        removedFromRevisionCache++;
      }
    } catch (final Throwable e) {
      fromBody = e;
      throw e;
    } finally {
      sweepHotCachesAndReport(fromBody, key -> key.getDatabaseId() == databaseId,
          () -> hotLookupCache.invalidateDatabase(databaseId), "database " + databaseId, removedFromRecordCache,
          removedFromFragmentCache, removedFromPageCache, removedFromRevisionCache);
    }
  }

  @Override
  public void clearCachesForResource(long databaseId, long resourceId) {
    StoredOverflowPages.GLOBAL.clear(databaseId, resourceId);
    // Before anything else, and unconditionally: these caches are keyed by (databaseId, resourceId,
    // revision, ...) and a reissued revision number or a resource recreated with the same ids would
    // otherwise be served its predecessor's names, paths, verdicts, records and warm markers.
    clearRevisionStateForResource(databaseId, resourceId);
    // try/catch/finally around the WHOLE body, not just around the HOT page sweep. The body's
    // exception is CAPTURED rather than left to propagate on its own, because a bare finally that
    // itself throws discards it outright — not even as a suppressed cause — and the body's failure is
    // the one an operator needs. It is rethrown below with the sweep's failure attached. The memoized
    // answers
    // are derived from these pages, and the loops above retire live off-heap frames and build
    // unbounded key lists — any of which can throw. When one did, this method unwound before the
    // memoized answers were ever swept, and truncateTo went on to re-issue the very revision numbers
    // those answers are keyed by: every later lookup at those revisions was served from discarded
    // history, permanently. The page sweep failing is bad; the page sweep failing SILENTLY while the
    // answers derived from it survive is unrecoverable, so the second sweep must not depend on the
    // first one finishing. clearAllCaches has had this guarantee all along.
    // CRITICAL FIX: Remove all pages belonging to this resource from global caches
    // This prevents cache pollution when resource is closed and recreated with same IDs
    // THREAD-SAFE: Collect keys first, then remove atomically to avoid concurrent modification
    // Declared OUTSIDE the try so the finally below can report what was actually removed before a
    // failure, rather than losing the tally with the frame.
    int removedFromRecordCache = 0;
    int removedFromFragmentCache = 0;
    int removedFromPageCache = 0;
    int removedFromRevisionCache = 0;

    // Holds the body's failure so the finally can attach the sweep's to it instead of replacing it.
    Throwable fromBody = null;

    try {

      // Clear RecordPageCache - unmap, then retire
      var recordKeysToRemove = new ArrayList<PageReference>();
      for (var entry : recordPageCache.asMap().entrySet()) {
        var key = entry.getKey();
        if (key.getDatabaseId() == databaseId && key.getResourceId() == resourceId) {
          recordKeysToRemove.add(key);
        }
      }
      for (var key : recordKeysToRemove) {
        // One step, so that what is retired is what was unmapped; see clearHotPageCache.
        KeyValueLeafPage page = recordPageCache.removeAndGet(key);
        if (page != null && !page.isClosed()) {
          // Teardown/destructive-admin path. NEVER force-release guards this thread does not own:
          // the sweep is database-scoped while the truncation that triggers it is resource-scoped, so
          // a live transaction on a sibling resource can be holding a guard on a page whose bytes were
          // never truncated — draining frees the frame under it. markOrphaned() + close() is the
          // guard-aware protocol TransactionIntentLog.closePage already uses: close() alone SKIPS a
          // guarded page without arranging any teardown, while the orphan bit makes the holder's last
          // releaseGuard() free the slot.
          if (page.getGuardCount() > 0) {
            GUARDED_PAGES_SWEPT.increment();
          }
          page.retire();
        }
        removedFromRecordCache++;
      }

      // Clear RecordPageFragmentCache - unmap, then retire
      var fragmentKeysToRemove = new ArrayList<PageReference>();
      for (var entry : recordPageFragmentCache.asMap().entrySet()) {
        var key = entry.getKey();
        if (key.getDatabaseId() == databaseId && key.getResourceId() == resourceId) {
          fragmentKeysToRemove.add(key);
        }
      }
      for (var key : fragmentKeysToRemove) {
        // One step, so that what is retired is what was unmapped; see clearHotPageCache.
        KeyValueLeafPage page = recordPageFragmentCache.removeAndGet(key);
        if (page != null && !page.isClosed()) {
          // See above: unmap, never drain a guard this thread does not own.
          if (page.getGuardCount() > 0) {
            GUARDED_PAGES_SWEPT.increment();
          }
          page.retire();
        }
        removedFromFragmentCache++;
      }

      // Clear PageCache
      var pageKeysToRemove = new ArrayList<PageReference>();
      for (var entry : pageCache.asMap().entrySet()) {
        var key = entry.getKey();
        if (key.getDatabaseId() == databaseId && key.getResourceId() == resourceId) {
          pageKeysToRemove.add(key);
        }
      }
      for (var key : pageKeysToRemove) {
        pageCache.remove(key); // Cache.remove() is thread-safe
        removedFromPageCache++;
      }

      // Clear RevisionRootPageCache
      var revisionKeysToRemove = new ArrayList<RevisionRootPageCacheKey>();
      for (var entry : revisionRootPageCache.asMap().entrySet()) {
        var key = entry.getKey();
        if (key.databaseId() == databaseId && key.resourceId() == resourceId) {
          revisionKeysToRemove.add(key);
        }
      }
      for (var key : revisionKeysToRemove) {
        revisionRootPageCache.remove(key); // Thread-safe
        removedFromRevisionCache++;
      }
    } catch (final Throwable e) {
      fromBody = e;
      throw e;
    } finally {
      sweepHotCachesAndReport(fromBody, key -> key.getDatabaseId() == databaseId && key.getResourceId() == resourceId,
          () -> hotLookupCache.invalidateResource(databaseId, resourceId),
          "resource (db=" + databaseId + ", res=" + resourceId + ')', removedFromRecordCache, removedFromFragmentCache,
          removedFromPageCache, removedFromRevisionCache);
    }
  }

  /**
   * Drop the HOT pages of one scope, then the memoized point-lookup answers DERIVED from them, then
   * report what the whole sweep removed.
   *
   * <p>
   * ONE copy for {@link #clearCachesForDatabase} and {@link #clearCachesForResource}, which differ
   * only in the key predicate and the invalidation scope. Stating the reasoning once is the point —
   * the alternative was two bodies whose identical rationale had to be kept in step by hand.
   * </p>
   *
   * <p>
   * <b>Pages first, answers second.</b> The answers are derived from the pages, so dropping them
   * first leaves a window in which a lookup racing the sweep re-memoizes the entries just removed out
   * of pages the sweep has not reached yet. Note what this ordering does NOT buy: a lookup that
   * already READ the pages before the page sweep can still admit its answer after the answer sweep
   * has passed. Nothing here closes that window — only the quiescence precondition documented on
   * {@link #clearHotPageCache} (nothing is reading the resource's file while it is truncated) does,
   * and it covers the memoized answers for exactly the same reason it covers the pages.
   * </p>
   *
   * <p>
   * <b>Both sweeps always run, and the first failure stays the reported one.</b> The page sweep
   * rethrows, so a plain sequential statement would let its exception skip the answer sweep — the
   * same wrong-data outcome as never sweeping, since the pages would be gone while every answer
   * derived from the discarded history survived under a revision number {@code truncateTo} is about
   * to re-issue. A {@code finally} would run the answer sweep but let ITS exception replace the page
   * sweep's, which is the diagnosis the caller actually needs; hence the explicit capture and
   * {@code addSuppressed}. The counters are logged before the rethrow, because a partially failed
   * sweep is precisely when they matter.
   * </p>
   *
   * <p>
   * The capture is {@code Throwable}, not {@code RuntimeException}. {@code clearHotPageCache} builds
   * a list over every cache entry and calls {@code retire()} on each, so an {@code OutOfMemoryError}
   * during a recovery sweep — or an {@code AssertionError} from a page invariant under {@code -ea} —
   * is a realistic escape, and narrowing the catch to {@code RuntimeException} would let exactly that
   * skip the answer sweep. That is the outcome the paragraph above says this method exists to
   * prevent, so the guarantee has to cover what can actually be thrown.
   * </p>
   *
   * @param fromBody the caller body's failure when it is already propagating, so this attaches its
   *        own rather than replacing it; {@code null} when the body completed normally
   * @param matches selects the HOT page-cache entries of this scope
   * @param answerSweep drops the memoized answers of this scope and returns how many it dropped
   * @param scope human-readable scope for the diagnostic log line
   * @param removedFromRecordCache record-page entries the caller already removed
   * @param removedFromFragmentCache record-fragment entries the caller already removed
   * @param removedFromPageCache page entries the caller already removed
   * @param removedFromRevisionCache revision-root entries the caller already removed
   */
  private void sweepHotCachesAndReport(final @Nullable Throwable fromBody, final Predicate<PageReference> matches,
      final IntSupplier answerSweep, final String scope, final int removedFromRecordCache,
      final int removedFromFragmentCache, final int removedFromPageCache, final int removedFromRevisionCache) {
    Throwable failure = null;
    try {
      clearHotPageCaches(matches);
    } catch (final RuntimeException | Error e) {
      failure = e;
    }
    int removedLookups = 0;
    try {
      removedLookups = answerSweep.getAsInt();
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    if (removedFromRecordCache + removedFromFragmentCache + removedFromPageCache + removedFromRevisionCache
        + removedLookups > 0) {
      LOGGER.debug(
          "Cleared caches for {}: RecordCache={}, FragmentCache={}, PageCache={}, RevisionCache={}, LookupCache={}",
          scope, removedFromRecordCache, removedFromFragmentCache, removedFromPageCache, removedFromRevisionCache,
          removedLookups);
    }
    if (failure == null) {
      return;
    }
    if (fromBody != null) {
      // The CALLER's body already failed, and its exception is in flight through the finally that
      // invoked this method. Throwing here would silently REPLACE it — Java drops an in-flight
      // exception when a finally completes abruptly, not even recording it as a cause — and the
      // body's failure is both the earlier one and the one that usually explains this one. Attach and
      // return, so the caller sees the original with this hanging off it.
      ShardedPageCache.retainCleanupFailure(fromBody, failure);
      return;
    }
    // Rethrown unwrapped, in the two shapes the catches above can produce. Neither sweep declares a
    // checked exception, so these are exhaustive and there is nothing to wrap.
    if (failure instanceof final RuntimeException runtime) {
      throw runtime;
    }
    throw (Error) failure;
  }

  /**
   * Sweep both HOT caches, guaranteeing the fragment cache is swept even if the leaf sweep throws.
   *
   * <p>
   * Sequential statements would not: the fragment cache is the one whose stale entries are silently
   * merged into a live leaf after truncation reuses their offsets, so letting an exception from the
   * leaf sweep skip it reaches the same wrong-data outcome as not calling it at all.
   * </p>
   */
  private void clearHotPageCaches(final Predicate<PageReference> matches) {
    Throwable failure = null;
    try {
      clearHotPageCache(hotLeafPageCache, matches);
    } catch (final RuntimeException | Error e) {
      failure = e;
    }
    try {
      clearHotPageCache(hotLeafFragmentCache.nativeImages(), matches);
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      clearHotPageCache(hotLeafFragmentCache.compactImages(), matches);
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      projectionBlobCache.invalidate(matches);
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    try {
      hotMiniPageCache.invalidate(matches);
    } catch (final RuntimeException | Error e) {
      failure = ShardedPageCache.retainCleanupFailure(failure, e);
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
  }

  /**
   * Drop every entry of a HOT page cache whose key matches.
   *
   * <p>
   * Both truncate/rollback paths depend on this: {@code truncateTo} shortens the data file and the
   * NEXT commit REUSES those offsets, so a HOT fragment cached under a reused offset would serve
   * pre-truncation bytes into a live merge — silent wrong data, no exception. Fragments are immutable
   * only while the file is append-only, which truncation ends.
   * </p>
   *
   * <p>
   * <b>Guards are NOT drained here</b>, unlike the record-page blocks above. A HOT chain fragment is
   * a SHARED cache entry held under a guard for the length of a merge, and draining that guard would
   * free the off-heap slot under it (torn read, or a {@code releaseGuard} underflow when the merge's
   * {@code finally} runs). Dropping the mapping is what the stale-offset hazard actually requires;
   * {@link CacheablePage#retire()} is guard-aware and defers the teardown to the last release, so the
   * slot is still reclaimed, just not out from under a live reader.
   * </p>
   *
   * <p>
   * <b>That deferral only exists for the FRAGMENT cache.</b> Entries of the HOT leaf-page cache are
   * handed out unguarded, so {@code retire()} on one frees its frame there and then — exactly what
   * ordinary eviction does to an unguarded page, and safe for the same reason: this sweep runs only
   * from truncate/rollback, whose documented precondition is that nothing is reading the resource's
   * file. What makes that precondition sufficient is that the sweep is RESOURCE-scoped (see
   * {@code Databases.clearCachesForResource}); a database-wide sweep would reach sibling resources
   * the precondition never covered, and free pages under their live readers.
   * </p>
   */
  private static int clearHotPageCache(final ShardedPageCache<HOTLeafPage> cache,
      final Predicate<PageReference> matches) {
    final List<PageReference> keysToRemove = new ArrayList<>();
    for (var entry : cache.asMap().entrySet()) {
      if (matches.test(entry.getKey())) {
        keysToRemove.add(entry.getKey());
      }
    }
    int removed = 0;
    Throwable failure = null;
    for (final PageReference key : keysToRemove) {
      // removeAndGet, NOT get-then-remove: the two-step version retires whatever the GET saw while
      // the REMOVE unmaps whatever is there now. A page cached between the two is then dropped from
      // every cache unclosed (a pinned frame for the process's life), and — worse — a page the
      // TransactionIntentLog claimed in between (see removeHOTLeavesFromCache, which exists because
      // one instance can be both a container page and a cache entry) is freed while the writer still
      // owns it for commit. One atomic step means we only ever retire the page we actually unmapped.
      try {
        final HOTLeafPage page = cache.removeAndGet(key);
        if (page != null && !page.isClosed()) {
          page.retire();
        }
        removed++;
      } catch (final RuntimeException | Error e) {
        failure = ShardedPageCache.retainCleanupFailure(failure, e);
      }
    }
    ShardedPageCache.rethrowCleanupFailure(failure);
    return removed;
  }

}
