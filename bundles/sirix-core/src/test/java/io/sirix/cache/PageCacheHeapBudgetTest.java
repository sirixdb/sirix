/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.page.AbstractForwardingPage;
import io.sirix.page.IndirectPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** MEM-303 at the page cache itself, with budgets small enough to count every object. */
final class PageCacheHeapBudgetTest {

  private static final int UNBOUNDED_ENTRIES = 100_000;

  private static PageReference key(final long offset) {
    return new PageReference().setKey(offset).setDatabaseId(1).setResourceId(1);
  }

  private static void assertInsideBudget(final PageCache cache) {
    final long retained = RetainedHeapCounter.retainedByParentPages(cache);
    assertTrue(retained <= cache.maxBytes(), () -> retained + " B retained, the budget is " + cache.maxBytes());
    assertTrue(cache.chargedBytes() <= cache.maxBytes());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 8, 32, 128})
  @Verifies("MEM-303")
  void theBudgetHoldsAfterEveryAdmissionAtEveryWindow(final int window) {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    for (int i = 0; i < 60; i++) {
      cache.put(key(i), ParentPages.indirectPage(Constants.INP_REFERENCE_COUNT, window - 1));
      assertInsideBudget(cache);
    }
    assertTrue(cache.chargedBytes() > cache.maxBytes() / 2, "the budget is there to be used");
  }

  @Test
  @Verifies("MEM-303")
  void theEntryBoundHoldsBesideTheBudgetForTheSmallestPages() {
    final PageCache cache = new PageCache(5, 4_000_000L);
    for (int i = 0; i < 40; i++) {
      cache.put(key(i), new IndirectPage());
      assertEquals(Math.min(i + 1, 5), cache.asMap().size());
    }
    assertEquals(5, cache.maxEntries());
    assertEquals(4_000_000L, cache.maxBytes());
  }

  @Test
  @Verifies("MEM-303")
  void aBudgetBelowTheEntryBoundStillHolds() {
    final PageCache cache = new PageCache(Integer.MAX_VALUE, 20_000L);
    for (int i = 0; i < 100; i++) {
      cache.put(key(i), ParentPages.indirectPage(3, 2));
      assertInsideBudget(cache);
    }
    assertTrue(cache.asMap().size() > 1);
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, 7L, 50_000L})
  @Verifies("MEM-303")
  void aPageLargerThanTheBudgetIsServedAndNotKept(final long budget) {
    final PageCache cache = new PageCache(10, budget);
    final IndirectPage large = ParentPages.indirectPage(1000, 31);
    assertSame(large, cache.get(key(1), (_, _) -> large));
    assertEquals(0, cache.asMap().size());
    assertEquals(0, cache.chargedBytes());
    assertSame(large, cache.get(key(1), (_, _) -> large), "the next read loads it again");
  }

  @Test
  void limitsThatCannotHoldAreRefused() {
    assertThrows(IllegalArgumentException.class, () -> new PageCache(0, 1L));
    assertThrows(IllegalArgumentException.class, () -> new PageCache(1, -1L));
  }

  @Test
  @Verifies("MEM-303")
  void pagesPutInOnlyWhenAbsentStayInsideTheBudget() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 400_000L);
    final IndirectPage parent = ParentPages.indirectPage(60, 0);
    cache.put(key(1_000_000), parent);
    for (int i = 0; i < 60; i++) {
      final IndirectPage page = ParentPages.indirectPage(200, 7);
      cache.putIfAbsent(key(i), page);
      parent.getOrCreateReference(i).setPage(page);
      cache.get(key(1_000_000));
      cache.putIfAbsent(key(1_000_000), new IndirectPage());
      assertInsideBudget(cache);
    }
    assertSame(parent, cache.get(key(1_000_000)));
  }

  /**
   * A leaf that a load put in gives its frame back when it leaves the cache, unless a reader holds
   * it.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1})
  void aLeafThatLeavesTheCacheIsClosedUnlessItIsGuarded(final int guards) {
    final KeyValueLeafPage leaf = mock(KeyValueLeafPage.class);
    when(leaf.getGuardCount()).thenReturn(guards);
    final PageCache cache = new PageCache(10, 4_000_000L);
    assertSame(leaf, cache.get(key(1), (_, _) -> leaf));
    cache.remove(key(1));
    verify(leaf, times(1 - guards)).close();
  }

  /** Item 4: swizzled references, added fragments and a second put leave no charge behind. */
  @Test
  @Verifies("MEM-303")
  void aPageChangedAfterItWasPutInGivesBackWhatItWasCharged() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    final List<PageReference> keys = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      final IndirectPage page = ParentPages.indirectPage(100, 2);
      keys.add(key(i));
      cache.put(keys.getLast(), page);
      for (int child = 0; child < 100; child++) {
        page.getOrCreateReference(child).setPage(ParentPages.indirectPage(1, 0));
        page.getOrCreateReference(child).addPageFragment(9, 9L);
      }
      if (i % 2 == 0) {
        cache.put(keys.getLast(), page);
      }
    }
    for (final PageReference key : keys) {
      cache.remove(key);
    }
    assertEquals(0, cache.chargedBytes());
    assertEquals(0, cache.asMap().size());
  }

  @Test
  @Verifies("MEM-303")
  void puttingAChangedPageInAgainChargesItsNewSize() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    final IndirectPage page = ParentPages.indirectPage(1024, 2);
    cache.put(key(1), page);
    final long before = cache.chargedBytes();
    for (int child = 0; child < 1024; child++) {
      page.getOrCreateReference(child).addPageFragment(1, 1L);
    }
    cache.put(key(1), page);
    assertEquals(before + 1024 * 8 * 2, cache.chargedBytes(), "two entries fill two words, a third needs two more");
    assertInsideBudget(cache);
  }

  /** Item 4: a page that keeps growing while it is cached is charged for it without a new put. */
  @Test
  @Verifies("MEM-303")
  void growthThatReadersReportIsCharged() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 400_000L);
    final List<HOTIndirectPage> pages = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      pages.add(ParentPages.hotIndirectPage(32, 31));
      cache.put(key(i), pages.getLast());
    }
    final long before = cache.chargedBytes();
    long reported = 0;
    for (int child = 0; child < 32; child++) {
      for (final HOTIndirectPage page : pages) {
        final long grown = page.cacheChildFirstKey(child, new byte[200]);
        reported += grown;
        cache.cachedPageGrew(grown);
        assertTrue(cache.chargedBytes() + 50_000L >= Math.min(before + reported, 350_000L - 60_000L),
            "at most an eighth of the budget is not charged yet");
      }
      assertInsideBudget(cache);
    }
  }

  /**
   * Items 4 and 5: charging a page that grew evicts others, which their cached parent then gives up.
   */
  @Test
  @Verifies("MEM-303")
  void pagesEvictedForOneThatGrewAreNotKeptAliveByTheirParent() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    final int children = 60;
    final IndirectPage parent = ParentPages.indirectPage(children, 0);
    cache.put(key(1_000_000), parent);
    for (int i = 0; i < children; i++) {
      final IndirectPage child = ParentPages.indirectPage(200, 7);
      cache.put(key(i), child);
      parent.referenceAt(i).setPage(child);
      cache.get(key(1_000_000));
    }
    assertEquals(children + 1, cache.asMap().size(), "everything fits before one page grows");
    final IndirectPage growing = (IndirectPage) parent.referenceAt(children - 1).getPage();
    final long before = growing.retainedHeapBytes();
    for (int i = 0; i < 200; i++) {
      for (int fragment = 0; fragment < 1_000; fragment++) {
        growing.referenceAt(i).addPageFragment(0, fragment);
      }
    }
    cache.cachedPageGrew(growing.retainedHeapBytes() - before);
    assertInsideBudget(cache);
  }

  /** Item 5: an evicted child that a second cached parent still points at is not kept alive by it. */
  @Test
  @Verifies("MEM-303")
  void aSwizzledReferenceOfAnotherCachedPageDoesNotKeepEvictedPagesAlive() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    final IndirectPage parent = ParentPages.indirectPage(200, 0);
    final PageReference parentKey = key(1_000_000);
    cache.put(parentKey, parent);
    for (int child = 0; child < 200; child++) {
      parent.getOrCreateReference(child).setPage(cache.get(key(child), (_, _) -> ParentPages.indirectPage(512, 7)));
      cache.get(parentKey); // the parent stays the page used most
      assertInsideBudget(cache);
    }
    assertSame(parent, cache.get(parentKey));
    int released = 0;
    for (int child = 0; child < 200; child++) {
      released += parent.getOrCreateReference(child).getPage() == null
          ? 1
          : 0;
    }
    assertTrue(released > 100, "most children were evicted, the parent let go of " + released);
  }

  /**
   * Item 9: pages that point at record pages alone are weighed when they come and when they leave,
   * however often the cache has to release the evicted ones.
   */
  @Test
  @Verifies("MEM-303")
  void pagesOfTheLastLevelAreNotVisitedForTheBoundOfOthers() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    final List<LastLevelPage> pages = new ArrayList<>();
    for (int i = 0; i < 1_000; i++) {
      pages.add(new LastLevelPage(ParentPages.indirectPage(100, 7)));
      cache.put(key(i), pages.getLast());
      assertTrue(cache.chargedBytes() <= cache.maxBytes());
    }
    assertInsideBudget(cache);
    assertTrue(cache.asMap().size() < 500, "most pages were evicted, in many rounds");
    for (final LastLevelPage page : pages) {
      assertEquals(0, page.walks, "references walked for other pages");
      assertEquals(cache.asMap().containsValue(page)
          ? 1
          : 2, page.weighings);
    }
  }

  /** An indirect page through which a read has reached a record page, counting its visits. */
  private static final class LastLevelPage extends AbstractForwardingPage {

    private final IndirectPage page;
    private int walks;
    private int weighings;

    private LastLevelPage(final IndirectPage page) {
      this.page = page;
    }

    @Override
    protected Page delegate() {
      return page;
    }

    @Override
    public boolean pointsAtRecordPagesOnly() {
      return true;
    }

    @Override
    public List<PageReference> getReferences() {
      walks++;
      return super.getReferences();
    }

    @Override
    public long retainedHeapBytes() {
      weighings++;
      return super.retainedHeapBytes();
    }
  }

  /** The same for a child that was evicted and settled before its reader swizzled it. */
  @Test
  @Verifies("MEM-303")
  void aPageSwizzledAfterItsEvictionIsReleasedByTheNextPagePutIn() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 400_000L);
    final IndirectPage parent = ParentPages.indirectPage(4, 0);
    cache.put(key(1_000_000), parent);
    final Page tooLarge = cache.get(key(1), (_, _) -> ParentPages.indirectPage(1024, 31));
    parent.getOrCreateReference(0).setPage(tooLarge);
    cache.swizzled(key(1), tooLarge);
    assertSame(tooLarge, parent.getOrCreateReference(0).getPage(), "its reader can use it");
    cache.put(key(2), new IndirectPage());
    assertInsideBudget(cache);
    assertSame(parent, cache.get(key(1_000_000)));
  }

  @Test
  @Verifies("MEM-303")
  void swizzlingACachedPageChargesNothing() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    final IndirectPage parent = ParentPages.indirectPage(4, 0);
    cache.put(key(1_000_000), parent);
    final Page child = cache.get(key(1), (_, _) -> ParentPages.indirectPage(1000, 7));
    parent.getOrCreateReference(0).setPage(child);
    final long charged = cache.chargedBytes();
    for (int i = 0; i < 100; i++) {
      cache.swizzled(key(1), child);
      cache.put(key(2), new IndirectPage());
      cache.remove(key(2));
    }
    assertSame(child, parent.getOrCreateReference(0).getPage(), "a cached child stays swizzled");
    assertEquals(charged, cache.chargedBytes());
  }

  /** The same for children that a writer removes or replaces instead of the policy evicting them. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("MEM-303")
  void aSwizzledReferenceDoesNotKeepRemovedOrReplacedPagesAlive(final boolean replace) {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 4_000_000L);
    final IndirectPage parent = ParentPages.indirectPage(200, 0);
    cache.put(key(1_000_000), parent);
    for (int child = 0; child < 200; child++) {
      final IndirectPage page = ParentPages.indirectPage(512, 7);
      cache.put(key(1), page);
      parent.getOrCreateReference(child).setPage(page);
      if (!replace) {
        cache.remove(key(1));
      }
      cache.get(key(1_000_000));
      assertInsideBudget(cache);
    }
  }

  @Test
  @Verifies("MEM-303")
  void aChildWithoutAStorageKeyStaysReachable() {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 400_000L);
    final IndirectPage parent = new IndirectPage();
    final IndirectPage unwritten = new IndirectPage();
    parent.getOrCreateReference(0).setPage(unwritten);
    cache.put(key(1_000_000), parent);
    for (int i = 0; i < 60; i++) {
      cache.put(key(i), ParentPages.indirectPage(100, 2));
      cache.get(key(1_000_000));
    }
    assertSame(unwritten, parent.getOrCreateReference(0).getPage());
  }

  /** Item 5: the reader's page stays complete after its eviction; the next read loads it again. */
  @Test
  @Verifies("MEM-303")
  void evictionLeavesTheReadersPageComplete() {
    final PageCache cache = new PageCache(1, 4_000_000L);
    final PageReference reference = key(1);
    final Page held = cache.get(reference, (_, _) -> ParentPages.indirectPage(1024, 2));
    reference.setPage(held);
    evictFirstPage(cache);
    assertNull(reference.getPage(), "the reference lets go of the evicted page");
    for (int child = 0; child < 1024; child++) {
      assertEquals(4096L * (child + 1), ((IndirectPage) held).referenceAt(child).getKey());
      assertEquals(2, ((IndirectPage) held).referenceAt(child).getPageFragments().size());
    }
    final Page reloaded = cache.get(reference, (_, _) -> ParentPages.indirectPage(1024, 2));
    assertNotSame(held, reloaded);
  }

  /**
   * An eviction that comes late must not clear a page another reader has put on the reference since.
   */
  @Test
  @Verifies("MEM-303")
  void replacingAPageKeepsTheNewPageOnItsReference() {
    final PageCache cache = new PageCache(1, 4_000_000L);
    final PageReference reference = key(1);
    cache.put(reference, new IndirectPage());
    final IndirectPage newer = new IndirectPage();
    reference.setPage(newer);
    evictFirstPage(cache);
    assertSame(newer, reference.getPage());
  }

  @Test
  @Verifies("MEM-303")
  void aHitLoadsNothing() {
    final PageCache cache = new PageCache(10, 4_000_000L);
    final AtomicInteger loads = new AtomicInteger();
    final Page first = cache.get(key(1), (_, _) -> {
      loads.incrementAndGet();
      return ParentPages.indirectPage(10, 2);
    });
    final long charged = cache.chargedBytes();
    for (int i = 0; i < 1000; i++) {
      assertSame(first, cache.get(key(1), (_, _) -> {
        loads.incrementAndGet();
        return ParentPages.indirectPage(10, 2);
      }));
    }
    assertEquals(1, loads.get());
    assertEquals(charged, cache.chargedBytes());
  }

  /**
   * The bound holds when an admission returns, also when another thread is in the middle of an
   * eviction.
   */
  @Test
  @Verifies("MEM-303")
  void anAdmissionWaitsForTheEvictionOfAnotherThread() throws Exception {
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 400_000L);
    final CountDownLatch evicting = new CountDownLatch(1);
    final CountDownLatch goOn = new CountDownLatch(1);
    final KeyValueLeafPage leaf = mock(KeyValueLeafPage.class);
    doAnswer(_ -> {
      evicting.countDown();
      goOn.await();
      return null;
    }).when(leaf).close();
    cache.get(key(1_000_000), (_, _) -> leaf);
    final AtomicLong retained = new AtomicLong();
    final Thread evictor = Thread.ofPlatform().daemon().start(() -> {
      for (int i = 0; evicting.getCount() > 0; i++) {
        cache.put(key(i), ParentPages.indirectPage(100, 7));
      }
    });
    evicting.await();
    final Thread admission = Thread.ofPlatform().daemon().start(() -> {
      cache.put(key(2_000_000), ParentPages.indirectPage(900, 7));
      retained.set(RetainedHeapCounter.retainedByParentPages(cache));
    });
    while (admission.getState() != Thread.State.WAITING && admission.getState() != Thread.State.TERMINATED) {
      Thread.onSpinWait();
    }
    goOn.countDown();
    admission.join();
    evictor.join();
    assertTrue(retained.get() > 0 && retained.get() <= cache.maxBytes(),
        () -> retained + " B retained when the admission returned, the budget is " + cache.maxBytes());
  }

  /**
   * Readers of several threads and one writer that replaces pages: every read returns the page of its
   * offset with everything the storage holds for it, at least as new as when the read began, and the
   * budget holds when they are done.
   */
  @Test
  @Verifies("MEM-303")
  void concurrentReadersAndOneWriterSeeCompletePagesInsideTheBudget() throws Exception {
    final int offsets = 64;
    final int children = 100;
    final PageCache cache = new PageCache(UNBOUNDED_ENTRIES, 300_000L);
    final AtomicLongArray versions = new AtomicLongArray(offsets);
    final AtomicLongArray removedBefore = new AtomicLongArray(offsets);
    final IndirectPage root = ParentPages.indirectPage(offsets, 0);
    cache.put(key(1_000_000), root);
    final List<Callable<Integer>> tasks = new ArrayList<>();
    for (int reader = 0; reader < 4; reader++) {
      final int seed = reader;
      tasks.add(() -> {
        int reads = 0;
        for (int i = 0; i < 20_000; i++) {
          final int offset = Math.floorMod(i * 31 + seed * 17, offsets);
          final long atLeast = removedBefore.get(offset);
          final PageReference reference = root.referenceAt(offset);
          final Page page = cache.get(key(offset), (_, _) -> stored(offset, versions.get(offset), children));
          reference.setPage(page);
          final PageReference last = ((IndirectPage) page).referenceAt(children - 1);
          assertNotNull(last);
          assertEquals(offset, last.getDatabaseId());
          assertTrue(last.getKey() >= atLeast, "a removed page was served again");
          reads++;
        }
        return reads;
      });
    }
    tasks.add(() -> {
      for (int i = 0; i < 5_000; i++) {
        final int offset = i * 7 % offsets;
        versions.incrementAndGet(offset);
        cache.remove(key(offset));
        removedBefore.set(offset, versions.get(offset));
        if (i % 3 == 0) {
          cache.put(key(offset), stored(offset, versions.get(offset), children));
        }
      }
      return 0;
    });
    try (ExecutorService threads = Executors.newFixedThreadPool(tasks.size())) {
      for (final Future<Integer> result : threads.invokeAll(tasks)) {
        result.get();
      }
    }
    cache.put(key(offsets), new IndirectPage());
    assertInsideBudget(cache);
    for (final PageReference key : List.copyOf(cache.asMap().keySet())) {
      cache.remove(key);
    }
    assertEquals(0, cache.chargedBytes());
  }

  /**
   * Offers the one-entry cache pages that are read more often until it gives the page of key 1 up.
   */
  private static void evictFirstPage(final PageCache cache) {
    for (int i = 0; i < 1_000 && cache.asMap().containsKey(key(1)); i++) {
      cache.get(key(2), (_, _) -> new IndirectPage());
    }
    assertNull(cache.get(key(1)), "the page of key 1 must be evicted");
  }

  private static IndirectPage stored(final int offset, final long version, final int children) {
    final IndirectPage page = new IndirectPage();
    for (int child = 0; child < children; child++) {
      page.getOrCreateReference(child).setKey(version).setDatabaseId(offset);
    }
    return page;
  }
}
