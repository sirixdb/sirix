/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * MEM-202 — proportional eviction up to the shortfall. The pressure listener receives the shortfall
 * in bytes and no frame cache has priority over another: record pages, HOT leaves, record fragments
 * and native HOT fragments each give in proportion to the frame bytes they hold, within two entries
 * of that share in one relief call and over a sequence of them, and within one entry of it where
 * only two caches hold frames. What a cache cannot give because the rest of it is guarded, the
 * others give in the same proportion. Relief stops once the frames it freed cover the shortfall
 * rounded up to one batch (2 MiB), and never evicts a guarded entry. A cache under its cap is not
 * shed by a quarter. A slot shortfall keeps the order record pages, HOT leaves, fragments,
 * restricted to the requesting class.
 *
 * <p>
 * The caches hold pages over real allocator frames of 64 KiB, so "freed" is measured twice: as
 * cache weight and as the bytes the allocator holds recycled.
 */
@MemPlanned(step = 2, value = {"MEM-202"})
@ResourceLock("FrameSlotAllocator.pressureListener")
final class PriorityEvictionTest {

  private static final long KIB = 1024L;
  private static final long MIB = 1024L * KIB;
  private static final long FRAME = 64 * KIB;
  private static final int FRAME_CLASS = FrameSlotAllocator.indexForSize(FRAME);
  /** The frame class of the request whose byte shortfall the byte cases hand to the listener. */
  private static final int REQUESTING_CLASS = 0;
  private static final long SMALL_FRAME = 32 * KIB;
  private static final int SMALL_CLASS = FrameSlotAllocator.indexForSize(SMALL_FRAME);
  private static final long BUDGET = 32 * MIB;
  private static final int RECORD_PAGES = 128;
  private static final int HOT_LEAVES = 64;
  private static final int RECORD_FRAGMENTS = 96;
  private static final int NATIVE_FRAGMENTS = 32;

  /** One cached page and the key it is cached under. */
  private record Entry(PageReference key, MemCachePageStub page) {
  }

  private final HeapCacheBudget heap = new HeapCacheBudget(Runtime.getRuntime().maxMemory(), ignored -> null);
  private final List<MemCachePageStub> guarded = new ArrayList<>();
  private FrameSlotAllocator.PressureListener previousListener;
  private FrameSlotAllocator allocator;
  private BufferManagerImpl manager;
  private long nextKey;

  @BeforeEach
  void setUp() {
    previousListener = FrameSlotAllocator.pressureListener();
    allocator = new FrameSlotAllocator(BUDGET);
  }

  @AfterEach
  void tearDown() {
    try {
      for (final MemCachePageStub page : guarded) {
        page.releaseGuard();
      }
      if (manager != null) {
        manager.close();
      }
    } finally {
      FrameSlotAllocator.setPressureListener(previousListener);
      allocator.shutdown();
    }
  }

  private void openManager(final Map<String, String> properties) {
    manager = MemCacheSeam.newBufferManager(FrameBudgetOracle.frameCommitLimit(allocator), properties, heap);
  }

  private List<Entry> fill(final ShardedPageCache<CacheablePage> cache, final int count) {
    return fill(cache, count, FRAME);
  }

  private List<Entry> fill(final ShardedPageCache<CacheablePage> cache, final int count, final long frameBytes) {
    final List<Entry> entries = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      final long index = nextKey++;
      final MemCachePageStub page = MemCachePageStub.overFrame(index, allocator, frameBytes);
      final PageReference key = MemCachePageStub.keyOf(index);
      cache.put(key, page);
      entries.add(new Entry(key, page));
    }
    return entries;
  }

  /** Guards every entry from {@code firstGuarded} on; the entries before it stay evictable. */
  private void guardFrom(final List<Entry> entries, final int firstGuarded) {
    for (int i = firstGuarded; i < entries.size(); i++) {
      assertTrue(entries.get(i).page().acquireGuard());
      guarded.add(entries.get(i).page());
    }
  }

  private static boolean cached(final ShardedPageCache<CacheablePage> cache, final Entry entry) {
    return cache.asMap().get(entry.key()) == entry.page();
  }

  private static long evictedBytes(final List<Entry> entries, final ShardedPageCache<CacheablePage> cache) {
    long evicted = 0L;
    for (final Entry entry : entries) {
      if (!cached(cache, entry)) {
        evicted += FRAME;
      }
    }
    return evicted;
  }

  private static void assertWithinShortfallAndOneBatch(final long freed, final long shortfall) {
    assertTrue(freed >= shortfall, "MEM-202: freed " + freed + " bytes must cover the shortfall " + shortfall);
    assertTrue(freed <= shortfall + MemCacheSeam.BATCH_BYTES,
        "MEM-202: freed " + freed + " bytes must not exceed shortfall " + shortfall + " by more than one batch");
  }

  /** The frame bytes {@code cache} holds; a stub page weighs exactly its frame. */
  private static long held(final ShardedPageCache<CacheablePage> cache) {
    return cache.getCurrentWeightBytes();
  }

  private static void assertWithinOneEntryOfShare(final String cache, final long evicted, final double share) {
    assertTrue(Math.abs(evicted - share) <= FRAME,
        "MEM-202: " + cache + " gave " + evicted + " bytes, its proportional share is " + share);
  }

  private static void assertWithinTwoEntriesOfShare(final String cache, final long evicted, final double share) {
    assertTrue(Math.abs(evicted - share) <= 2 * FRAME,
        "MEM-202: " + cache + " gave " + evicted + " bytes, its proportional share is " + share);
  }

  @Test
  @DisplayName("MEM-202: a shortfall of one frame takes one batch from every cache in proportion to what it holds")
  void aShortfallOfOneFrameTakesItsShareFromEveryCache() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final ShardedPageCache<CacheablePage> nativeFragments = MemCacheSeam.nativeHotFragments(manager);
    final List<Entry> pageEntries = fill(pages, RECORD_PAGES);
    final List<Entry> leafEntries = fill(leaves, HOT_LEAVES);
    final List<Entry> fragmentEntries = fill(fragments, RECORD_FRAGMENTS);
    final List<Entry> nativeEntries = fill(nativeFragments, NATIVE_FRAGMENTS);
    final double heldByAll = held(pages) + held(leaves) + held(fragments) + held(nativeFragments);
    final double pageShare = held(pages) / heldByAll;
    final double leafShare = held(leaves) / heldByAll;
    final double fragmentShare = held(fragments) / heldByAll;
    final double nativeShare = held(nativeFragments) / heldByAll;
    final long recycledBefore = FrameBudgetOracle.recycledBytes(allocator, FRAME_CLASS);

    MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

    final long fromPages = evictedBytes(pageEntries, pages);
    final long fromLeaves = evictedBytes(leafEntries, leaves);
    final long fromFragments = evictedBytes(fragmentEntries, fragments);
    final long fromNative = evictedBytes(nativeEntries, nativeFragments);
    final long freed = fromPages + fromLeaves + fromFragments + fromNative;
    assertWithinShortfallAndOneBatch(freed, FRAME);
    assertEquals(freed, FrameBudgetOracle.recycledBytes(allocator, FRAME_CLASS) - recycledBefore,
        "MEM-202: freed frames enter their class's recycled set");
    assertWithinOneEntryOfShare("record pages", fromPages, freed * pageShare);
    assertWithinOneEntryOfShare("HOT leaves", fromLeaves, freed * leafShare);
    assertWithinOneEntryOfShare("record fragments", fromFragments, freed * fragmentShare);
    assertWithinOneEntryOfShare("native HOT fragments", fromNative, freed * nativeShare);
  }

  @Test
  @DisplayName("MEM-202: what a guarded cache cannot give, the others give in proportion to what they hold")
  void whatAGuardedCacheCannotGiveTheOthersGive() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final ShardedPageCache<CacheablePage> nativeFragments = MemCacheSeam.nativeHotFragments(manager);
    final List<Entry> pageEntries = fill(pages, RECORD_PAGES);
    final List<Entry> leafEntries = fill(leaves, HOT_LEAVES);
    final List<Entry> fragmentEntries = fill(fragments, RECORD_FRAGMENTS);
    final List<Entry> nativeEntries = fill(nativeFragments, NATIVE_FRAGMENTS);
    final int unguardedPages = 16;
    guardFrom(pageEntries, unguardedPages);
    final long shortfall = 3 * MIB;
    final double heldByAll = held(pages) + held(leaves) + held(fragments) + held(nativeFragments);
    assertTrue(shortfall * (held(pages) / heldByAll) > unguardedPages * FRAME,
        "the record pages' share must exceed what they can give, or nothing is handed on");
    final double heldByOthers = held(leaves) + held(fragments) + held(nativeFragments);
    final double leafShare = held(leaves) / heldByOthers;
    final double fragmentShare = held(fragments) / heldByOthers;
    final double nativeShare = held(nativeFragments) / heldByOthers;

    MemCacheSeam.firePressureBytes(shortfall, REQUESTING_CLASS);

    final long fromPages = evictedBytes(pageEntries, pages);
    final long fromLeaves = evictedBytes(leafEntries, leaves);
    final long fromFragments = evictedBytes(fragmentEntries, fragments);
    final long fromNative = evictedBytes(nativeEntries, nativeFragments);
    assertEquals(unguardedPages * FRAME, fromPages, "MEM-202: the guarded cache gives every unguarded page");
    for (int i = unguardedPages; i < pageEntries.size(); i++) {
      assertTrue(cached(pages, pageEntries.get(i)), "MEM-202: a guarded record page is never evicted");
    }
    final long fromOthers = fromLeaves + fromFragments + fromNative;
    assertWithinShortfallAndOneBatch(fromPages + fromOthers, shortfall);
    assertWithinOneEntryOfShare("HOT leaves", fromLeaves, fromOthers * leafShare);
    assertWithinOneEntryOfShare("record fragments", fromFragments, fromOthers * fragmentShare);
    assertWithinOneEntryOfShare("native HOT fragments", fromNative, fromOthers * nativeShare);
  }

  @Test
  @DisplayName("MEM-202: a cache guarded through several calls owes nothing once its guards are released")
  void aGuardedCacheOwesNothingOnceItsGuardsAreReleased() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final List<Entry> pageEntries = fill(pages, 64);
    final List<Entry> fragmentEntries = fill(fragments, 320);
    guardFrom(pageEntries, 0);
    final int guardedCalls = 4;
    for (int call = 0; call < guardedCalls; call++) {
      MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);
    }
    assertEquals(0L, evictedBytes(pageEntries, pages), "MEM-202: a guarded record page is never evicted");
    final long fromFragmentsWhileGuarded = evictedBytes(fragmentEntries, fragments);
    assertEquals(guardedCalls * MemCacheSeam.BATCH_BYTES, fromFragmentsWhileGuarded,
        "MEM-202: the fragments give what the guarded cache cannot");
    for (final Entry entry : pageEntries) {
      entry.page().releaseGuard();
    }
    guarded.clear();
    final double pageShare = held(pages) / (double) (held(pages) + held(fragments));

    MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

    final long fromPages = evictedBytes(pageEntries, pages);
    final long fromFragments = evictedBytes(fragmentEntries, fragments) - fromFragmentsWhileGuarded;
    assertEquals(MemCacheSeam.BATCH_BYTES, fromPages + fromFragments);
    assertWithinOneEntryOfShare("record pages, after their guards were released", fromPages,
        MemCacheSeam.BATCH_BYTES * pageShare);
  }

  @Test
  @DisplayName("MEM-202: a carried remainder stays the same bytes when the caches shrink between calls")
  void aCarriedRemainderHoldsWhileTheCachesChangeSize() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    // Weight-only pages: 16 leaves beside 1,008 fragments, so the leaves' share of a batch is half an
    // entry.
    final List<PageReference> fragmentKeys = new ArrayList<>();
    for (int i = 0; i < 16 + 1_008; i++) {
      final long index = nextKey++;
      final PageReference key = MemCachePageStub.keyOf(index);
      if (i < 16) {
        leaves.put(key, MemCachePageStub.weighing(index, FRAME));
      } else {
        fragments.put(key, MemCachePageStub.weighing(index, FRAME));
        fragmentKeys.add(key);
      }
    }
    final long leavesAtStart = held(leaves);
    double leafShare = MemCacheSeam.BATCH_BYTES * (held(leaves) / (double) (held(leaves) + held(fragments)));

    MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

    assertWithinOneEntryOfShare("HOT leaves in the large pool", leavesAtStart - held(leaves), leafShare);
    // The fragment cache shrinks to 48 entries by other means: the leaves now hold a quarter of the
    // frames.
    for (final PageReference key : fragmentKeys) {
      if (held(fragments) > 48 * FRAME) {
        fragments.remove(key);
      }
    }
    assertEquals(48 * FRAME, held(fragments));
    leafShare += MemCacheSeam.BATCH_BYTES * (held(leaves) / (double) (held(leaves) + held(fragments)));

    MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

    assertWithinOneEntryOfShare("HOT leaves over both calls", leavesAtStart - held(leaves), leafShare);
  }

  @Test
  @DisplayName("MEM-202: caches equally far behind give in the order fragments, native fragments, pages, leaves")
  void cachesEquallyFarBehindGiveInTheStatedOrder() {
    openManager(Map.of());
    final List<ShardedPageCache<CacheablePage>> statedOrder = List.of(MemCacheSeam.recordFragments(manager),
        MemCacheSeam.nativeHotFragments(manager), MemCacheSeam.recordPages(manager), MemCacheSeam.hotLeaves(manager));
    // Entries of one batch each: a relief call evicts exactly one, so every call shows one decision.
    final int entries = 8;
    for (final ShardedPageCache<CacheablePage> cache : statedOrder) {
      for (int i = 0; i < entries; i++) {
        final long index = nextKey++;
        cache.put(MemCachePageStub.keyOf(index), MemCachePageStub.weighing(index, MemCacheSeam.BATCH_BYTES));
      }
    }

    // Before the first relief all four are level. Whoever gave is ahead afterwards, and the others
    // stay level with each other: the next call shows the order among them.
    for (int call = 0; call < statedOrder.size(); call++) {
      MemCacheSeam.firePressureBytes(1L, REQUESTING_CLASS);

      for (int cache = 0; cache < statedOrder.size(); cache++) {
        assertEquals((cache <= call
            ? entries - 1
            : entries) * MemCacheSeam.BATCH_BYTES, held(statedOrder.get(cache)),
            "MEM-202: after call " + (call + 1) + ", cache " + (cache + 1) + " of the stated order");
      }
    }
  }

  @Test
  @DisplayName("MEM-202: a small cache in use beside a large cold one loses only its share of repeated shortfalls")
  void aSmallCacheInUseLosesOnlyItsShare() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final int smallCache = 16;
    final List<Entry> leafEntries = fill(leaves, smallCache);
    final List<Entry> fragmentEntries = fill(fragments, 304);
    final int calls = 4;
    assertTrue(calls * MemCacheSeam.BATCH_BYTES >= 8 * smallCache * FRAME,
        "the shortfalls together must ask for several times what the small cache holds");
    double leafShare = 0.0;
    long freed = 0L;

    for (int call = 0; call < calls; call++) {
      // In use: every HOT leaf still cached is read between two shortfalls. Which entries a cache gives
      // is its own clock's matter (MEM-108, ShardedPageCacheClockEvictionTest); this asserts how much.
      for (final Entry entry : leafEntries) {
        if (cached(leaves, entry)) {
          leaves.get(entry.key());
        }
      }
      final double share = (double) held(leaves) / (held(leaves) + held(fragments));

      MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

      final long freedSoFar = evictedBytes(leafEntries, leaves) + evictedBytes(fragmentEntries, fragments);
      leafShare += (freedSoFar - freed) * share;
      freed = freedSoFar;
      assertWithinOneEntryOfShare("HOT leaves after call " + (call + 1), evictedBytes(leafEntries, leaves), leafShare);
    }

    assertWithinShortfallAndOneBatch(freed, (calls - 1) * MemCacheSeam.BATCH_BYTES + FRAME);
    assertTrue(evictedBytes(leafEntries, leaves) < smallCache * FRAME / 2,
        "MEM-202: the small cache keeps most of its entries; it gave " + evictedBytes(leafEntries, leaves));
  }

  @Test
  @DisplayName("MEM-202: a cache whose share of one call is below one entry gives an entry every so many calls")
  void aShareBelowOneEntryIsCarriedAcrossCalls() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final List<Entry> pageEntries = fill(pages, 4);
    final List<Entry> fragmentEntries = fill(fragments, 316);
    final int calls = 5;
    double pageShare = 0.0;
    long freed = 0L;

    for (int call = 0; call < calls; call++) {
      final double share = (double) held(pages) / (held(pages) + held(fragments));
      assertTrue(MemCacheSeam.BATCH_BYTES * share < FRAME,
          "the record pages' share of one call must be below one entry");

      MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

      final long freedSoFar = evictedBytes(pageEntries, pages) + evictedBytes(fragmentEntries, fragments);
      pageShare += (freedSoFar - freed) * share;
      freed = freedSoFar;
      assertWithinOneEntryOfShare("record pages after call " + (call + 1), evictedBytes(pageEntries, pages), pageShare);
    }

    assertTrue(pageShare >= FRAME, "over the sequence the record pages owe at least one entry: " + pageShare);
    assertTrue(evictedBytes(pageEntries, pages) >= FRAME, "MEM-202: the carried remainder is paid");
    assertTrue(evictedBytes(pageEntries, pages) < calls * FRAME, "MEM-202: not one entry per call");
  }

  @Test
  @DisplayName("MEM-202: one dominant cache beside three small ones stays within two entries of its share")
  void aDominantCacheBesideSmallOnesStaysWithinTwoEntriesOfItsShare() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final ShardedPageCache<CacheablePage> nativeFragments = MemCacheSeam.nativeHotFragments(manager);
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final int small = 6;
    final List<List<Entry>> entries =
        List.of(fill(fragments, 340), fill(nativeFragments, small), fill(pages, small), fill(leaves, small));
    final List<ShardedPageCache<CacheablePage>> caches = List.of(fragments, nativeFragments, pages, leaves);
    final int calls = 8;
    final double[] owed = new double[caches.size()];
    final long[] evicted = new long[caches.size()];
    long freed = 0L;
    double furthest = 0.0;

    for (int call = 0; call < calls; call++) {
      double heldByAll = 0.0;
      for (final ShardedPageCache<CacheablePage> cache : caches) {
        heldByAll += held(cache);
      }
      final double[] share = new double[caches.size()];
      for (int cache = 0; cache < caches.size(); cache++) {
        share[cache] = held(caches.get(cache)) / heldByAll;
      }

      MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

      long freedSoFar = 0L;
      for (int cache = 0; cache < caches.size(); cache++) {
        evicted[cache] = evictedBytes(entries.get(cache), caches.get(cache));
        freedSoFar += evicted[cache];
      }
      for (int cache = 0; cache < caches.size(); cache++) {
        owed[cache] += (freedSoFar - freed) * share[cache];
        assertWithinTwoEntriesOfShare("cache " + (cache + 1) + " of the stated order after call " + (call + 1),
            evicted[cache], owed[cache]);
        furthest = Math.max(furthest, Math.abs(evicted[cache] - owed[cache]));
      }
      freed = freedSoFar;
    }

    assertTrue(furthest > FRAME, "this configuration has to drive a cache more than one entry from its share, "
        + "or it no longer exercises the bound: the furthest was " + furthest + " bytes");
  }

  @Test
  @DisplayName("MEM-202: shares follow the frame bytes a cache holds, not the heap its HOT leaves also weigh")
  void sharesFollowFrameBytesNotCacheWeight() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final int leafCount = 64;
    final int sideReferences = 400;
    try (Arena arena = Arena.ofConfined()) {
      final List<HOTLeafPage> hotLeaves = new ArrayList<>(leafCount);
      for (int i = 0; i < leafCount; i++) {
        final HOTLeafPage leaf = new HOTLeafPage(nextKey, 1, IndexType.PROJECTION, arena.allocate(FRAME), null,
            new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
        for (int index = 0; index < sideReferences; index++) {
          leaf.setPageReference(index, new PageReference().setKey(index + 1L));
        }
        leaves.put(MemCachePageStub.keyOf(nextKey++), leaf);
        hotLeaves.add(leaf);
      }
      final List<Entry> fragmentEntries = fill(fragments, 192);
      final long leafFrames = leafCount * FRAME;
      assertTrue(held(leaves) >= leafFrames + leafFrames / 2,
          "the leaves must weigh much more than their frames, or weight and frame bytes give the same share");
      final double frameShare = (double) leafFrames / (leafFrames + held(fragments));
      final double weightShare = (double) held(leaves) / (held(leaves) + held(fragments));

      MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

      long fromLeaves = 0L;
      for (final HOTLeafPage leaf : hotLeaves) {
        if (leaf.isClosed()) {
          fromLeaves += FRAME;
        }
      }
      final long freed = fromLeaves + evictedBytes(fragmentEntries, fragments);
      assertWithinShortfallAndOneBatch(freed, FRAME);
      assertTrue(freed * (weightShare - frameShare) > 2 * FRAME,
          "the two shares must differ by more than the tolerance");
      assertWithinOneEntryOfShare("HOT leaves", fromLeaves, freed * frameShare);
      // The leaves' frames belong to the arena: nothing may reach them once it is closed.
      leaves.clear();
    }
  }

  @Test
  @DisplayName("MEM-202: the two fragment caches shed in proportion to their weights, within one entry")
  void theFragmentTierShedsInProportionToTheWeightsOfItsTwoCaches() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final ShardedPageCache<CacheablePage> nativeFragments = MemCacheSeam.nativeHotFragments(manager);
    final List<Entry> pageEntries = fill(pages, RECORD_PAGES);
    final List<Entry> leafEntries = fill(leaves, HOT_LEAVES);
    final List<Entry> fragmentEntries = fill(fragments, RECORD_FRAGMENTS);
    final List<Entry> nativeEntries = fill(nativeFragments, NATIVE_FRAGMENTS);
    final int unguarded = 8;
    guardFrom(pageEntries, unguarded);
    guardFrom(leafEntries, unguarded);
    final long fragmentWeight = fragments.getCurrentWeightBytes();
    final long nativeWeight = nativeFragments.getCurrentWeightBytes();
    final long shortfall = 2L * unguarded * FRAME + 4 * MIB;

    MemCacheSeam.firePressureBytes(shortfall, REQUESTING_CLASS);

    assertEquals(unguarded * FRAME, evictedBytes(pageEntries, pages), "MEM-202: record pages first");
    assertEquals(unguarded * FRAME, evictedBytes(leafEntries, leaves), "MEM-202: HOT leaves second");
    final long fromFragments = evictedBytes(fragmentEntries, fragments);
    final long fromNative = evictedBytes(nativeEntries, nativeFragments);
    final long tier = fromFragments + fromNative;
    assertWithinShortfallAndOneBatch(2L * unguarded * FRAME + tier, shortfall);
    final long expectedFragments = tier * fragmentWeight / (fragmentWeight + nativeWeight);
    final long expectedNative = tier * nativeWeight / (fragmentWeight + nativeWeight);
    assertTrue(Math.abs(fromFragments - expectedFragments) <= FRAME, "MEM-202: record fragments shed " + fromFragments
        + " of " + tier + ", proportional share " + expectedFragments);
    assertTrue(Math.abs(fromNative - expectedNative) <= FRAME,
        "MEM-202: native HOT fragments shed " + fromNative + " of " + tier + ", proportional share " + expectedNative);
  }

  @Test
  @DisplayName("MEM-202: a guarded entry is never evicted, however large the shortfall")
  void aGuardedEntryIsNeverEvicted() {
    openManager(Map.of());
    final List<ShardedPageCache<CacheablePage>> caches =
        List.of(MemCacheSeam.recordPages(manager), MemCacheSeam.hotLeaves(manager),
            MemCacheSeam.recordFragments(manager), MemCacheSeam.nativeHotFragments(manager));
    final List<List<Entry>> entries = new ArrayList<>();
    for (final ShardedPageCache<CacheablePage> cache : caches) {
      final List<Entry> filled = fill(cache, 32);
      guardFrom(filled, 24);
      entries.add(filled);
    }

    MemCacheSeam.firePressureBytes(BUDGET, REQUESTING_CLASS);

    for (int tier = 0; tier < caches.size(); tier++) {
      for (int i = 0; i < 32; i++) {
        final Entry entry = entries.get(tier).get(i);
        if (i >= 24) {
          assertTrue(cached(caches.get(tier), entry), "MEM-202: guarded entry " + i + " of tier " + tier + " evicted");
          assertFalse(entry.page().isTornDown(), "MEM-202: a guarded page must stay open");
        } else {
          assertFalse(cached(caches.get(tier), entry),
              "MEM-202: a shortfall beyond all unguarded frames must evict unguarded entry " + i + " of tier " + tier);
        }
      }
    }
  }

  @Test
  @DisplayName("MEM-202: a cache is not shed by a quarter of what it holds")
  void aCacheIsNotShedByAQuarter() {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final List<Entry> entries = fill(pages, 320);
    final long held = pages.getCurrentWeightBytes();

    MemCacheSeam.firePressureBytes(FRAME, REQUESTING_CLASS);

    final long freed = evictedBytes(entries, pages);
    assertWithinShortfallAndOneBatch(freed, FRAME);
    assertTrue(freed < held / 4, "MEM-202: shedding " + freed + " of " + held + " held is the blanket quarter");
  }

  @Test
  @Timeout(60)
  @MemPlanned(step = 2, value = {"MEM-202", "MEM-103"})
  @DisplayName("MEM-202: the allocator hands the listener the kind, amount and class of the refused request")
  void theAllocatorHandsTheListenerTheKindAmountAndClassOfTheRefusedRequest() {
    final long limit = FrameBudgetOracle.frameCommitLimit(allocator);
    final List<MemorySegment> held = new ArrayList<>();
    for (long charged = 0; charged < limit; charged += FRAME) {
      held.add(allocator.allocate(FRAME));
    }
    MemorySegment small = null;
    try (MemPoolSeam.PressureProbe probe = MemPoolSeam.installPressureProbe()) {
      probe.onPressure(() -> allocator.release(held.remove(held.size() - 1)));

      try {
        small = allocator.allocate(FrameSlotAllocator.SIZE_CLASSES[0]);
      } catch (final OutOfMemoryError starved) {
        // JUnit aborts the whole run on an OutOfMemoryError; report it as this test's failure.
        fail("MEM-202: a 4 KiB frame must be allocatable once the listener released a frame: " + starved.getMessage(),
            starved);
      }

      assertFalse(probe.invocations().isEmpty(), "MEM-202: the refusal must reach the listener");
      final MemPoolSeam.PressureRequest request = MemPoolSeam.PressureRequest.decode(probe.invocations().get(0));
      assertFalse(request.slotShortfall(), "MEM-103: a full budget is a byte shortfall");
      assertEquals(FrameSlotAllocator.SIZE_CLASSES[0], request.amount(),
          "MEM-202: the shortfall is charged - (L - s) = one 4 KiB frame at a full budget");
      assertEquals(0, request.requestingClass(), "MEM-103: the listener learns the requesting frame class");
    } finally {
      if (small != null) {
        allocator.release(small);
      }
      held.forEach(allocator::release);
    }
  }

  /** Class {@link #FRAME_CLASS} has {@code slots} slots of address space; budget is left. */
  private void useAllocatorWithFrameClassCappedAt(final long slots) {
    allocator.shutdown();
    allocator =
        MemCacheSeam.newBoundedAllocator(BUDGET, RecordingVirtualMemory.withOsPageBytes(4096L), FRAME_CLASS, slots);
  }

  private void assertFrameClassExhaustedWithBudgetLeft() {
    assertEquals(allocator.slotCount(FRAME_CLASS), allocator.liveSlotCount(FRAME_CLASS),
        "the class must have no slot left");
    assertTrue(allocator.getPhysicalMemoryBytes() + FRAME <= FrameBudgetOracle.frameCommitLimit(allocator),
        "the budget must have room left, so this is slot pressure and not byte pressure");
  }

  @Test
  @DisplayName("MEM-202: a slot shortfall evicts one frame of the requesting class and no other class")
  void aSlotShortfallEvictsOneFrameOfTheRequestingClassOnly() {
    useAllocatorWithFrameClassCappedAt(64);
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final ShardedPageCache<CacheablePage> nativeFragments = MemCacheSeam.nativeHotFragments(manager);
    // The other class goes first, so the clock order meets its frames before the class-c frames.
    final List<Entry> smallEntries = fill(pages, 8, SMALL_FRAME);
    final List<Entry> pageEntries = fill(pages, 24);
    final List<Entry> leafEntries = fill(leaves, 16);
    final List<Entry> fragmentEntries = fill(fragments, 16);
    final List<Entry> nativeEntries = fill(nativeFragments, 8);
    assertFrameClassExhaustedWithBudgetLeft();
    final long recycledSmall = FrameBudgetOracle.recycledBytes(allocator, SMALL_CLASS);
    final long committed = allocator.getPhysicalMemoryBytes();

    MemCacheSeam.fireSlotPressure(FRAME_CLASS);

    assertEquals(1, allocator.recycledSlotCount(FRAME_CLASS), "MEM-202: eviction stops once one slot is recycled");
    assertEquals(FRAME, evictedBytes(pageEntries, pages), "MEM-202: the record-page tier gives that slot first");
    assertEquals(0L, evictedBytes(smallEntries, pages), "MEM-202: frames of other classes are retained");
    assertEquals(recycledSmall, FrameBudgetOracle.recycledBytes(allocator, SMALL_CLASS));
    assertEquals(0L, evictedBytes(leafEntries, leaves), "MEM-202: later tiers hold while the earlier one has a frame");
    assertEquals(0L, evictedBytes(fragmentEntries, fragments));
    assertEquals(0L, evictedBytes(nativeEntries, nativeFragments));
    assertEquals(committed, allocator.getPhysicalMemoryBytes(), "MEM-103: slot relief transfers no bytes");
  }

  @Test
  @DisplayName("MEM-202: a slot shortfall keeps the tier order, restricted to the requesting class")
  void aSlotShortfallKeepsTheTierOrderRestrictedToTheClass() {
    useAllocatorWithFrameClassCappedAt(64);
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> pages = MemCacheSeam.recordPages(manager);
    final ShardedPageCache<CacheablePage> leaves = MemCacheSeam.hotLeaves(manager);
    final ShardedPageCache<CacheablePage> fragments = MemCacheSeam.recordFragments(manager);
    final List<Entry> smallEntries = fill(pages, 8, SMALL_FRAME);
    final List<Entry> pageEntries = fill(pages, 24);
    final List<Entry> leafEntries = fill(leaves, 24);
    final List<Entry> fragmentEntries = fill(fragments, 16);
    guardFrom(pageEntries, 0);
    assertFrameClassExhaustedWithBudgetLeft();

    MemCacheSeam.fireSlotPressure(FRAME_CLASS);

    assertEquals(1, allocator.recycledSlotCount(FRAME_CLASS), "MEM-202: exactly one slot of the class is recycled");
    assertEquals(0L, evictedBytes(pageEntries, pages), "MEM-202: guarded record pages are never evicted");
    assertEquals(0L, evictedBytes(smallEntries, pages),
        "MEM-202: unguarded frames of another class are not eligible, however early the tier");
    assertEquals(FRAME, evictedBytes(leafEntries, leaves), "MEM-202: the next tier gives the slot");
    assertEquals(0L, evictedBytes(fragmentEntries, fragments), "MEM-202: fragments hold while HOT leaves can give one");
  }
}
