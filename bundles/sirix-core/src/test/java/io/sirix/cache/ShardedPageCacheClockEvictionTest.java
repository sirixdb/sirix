/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.foreign.Arena;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The clock eviction of {@link ShardedPageCache}, as its two callers need it: byte relief on the
 * allocator's refusal path (MEM-202: evict unguarded pages in clock order until the freed weight
 * covers the request) and the cap of a cache that has one (MEM-201: a cap is a maximum).
 */
@Timeout(60)
final class ShardedPageCacheClockEvictionTest {

  private static final long PAGE_BYTES = 1024L;
  private static final long NO_CAP = 0L;

  private static PageReference keyFor(final long key) {
    return new PageReference().setKey(key).setDatabaseId(1).setResourceId(1);
  }

  /** {@code count} pages under keys {@code 0..count-1}; a real page is hot once it is cached. */
  private static ClockPage[] fill(final ShardedPageCache<ClockPage> cache, final int count) {
    final ClockPage[] pages = new ClockPage[count];
    for (int i = 0; i < count; i++) {
      pages[i] = new ClockPage(i);
      cache.put(keyFor(i), pages[i]);
    }
    return pages;
  }

  private static void cool(final ClockPage[] pages) {
    for (final ClockPage page : pages) {
      page.clearHot();
    }
  }

  private static int closed(final ClockPage[] pages) {
    int closed = 0;
    for (final ClockPage page : pages) {
      if (page.isClosed()) {
        closed++;
      }
    }
    return closed;
  }

  @Test
  @DisplayName("MEM-202: byte relief frees at least the request and less than one page more")
  void byteReliefFreesTheRequestRoundedUpToAPage() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 16);
    cool(pages);

    assertEquals(3 * PAGE_BYTES, cache.evictBytesUnderPressure(2 * PAGE_BYTES + 1));

    assertEquals(3, closed(pages));
    assertEquals(13 * PAGE_BYTES, cache.getCurrentWeightBytes());
    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES), "an exact request is not rounded up");
    assertEquals(4, closed(pages));
  }

  @Test
  @DisplayName("MEM-202: byte relief counts the native memory a HOT leaf frees, not the heap it also weighs")
  void byteReliefCountsNativeMemory() {
    final int leafCount = 128;
    final int requestedLeaves = 96;
    final long leafBytes = HOTLeafPage.DEFAULT_SIZE;
    try (Arena arena = Arena.ofConfined()) {
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final HOTLeafPage[] leaves = new HOTLeafPage[leafCount];
      for (int i = 0; i < leafCount; i++) {
        leaves[i] = new HOTLeafPage(i, 1, IndexType.PROJECTION, arena.allocate(leafBytes), null,
            new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
        cache.put(keyFor(i), leaves[i]);
      }
      final long heapShare = cache.getCurrentWeightBytes() / leafCount - leafBytes;
      assertTrue(requestedLeaves * heapShare >= leafBytes,
          "the heap the requested leaves weigh must add up to a leaf, or weight and memory ask for the same: "
              + heapShare);

      assertEquals(requestedLeaves * leafBytes, cache.evictBytesUnderPressure(requestedLeaves * leafBytes),
          "the frames of exactly the requested leaves are freed");

      int closed = 0;
      for (final HOTLeafPage leaf : leaves) {
        if (leaf.isClosed()) {
          closed++;
        }
      }
      assertEquals(requestedLeaves, closed);
      cache.clear();
    }
  }

  @Test
  @DisplayName("MEM-202: a request for nothing, or of an empty cache, evicts nothing")
  void byteReliefOfNothing() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    assertEquals(0L, cache.evictBytesUnderPressure(PAGE_BYTES), "an empty cache has nothing to give");
    final ClockPage[] pages = fill(cache, 4);
    cool(pages);

    assertEquals(0L, cache.evictBytesUnderPressure(0L));
    assertEquals(0L, cache.evictBytesUnderPressure(-PAGE_BYTES));

    assertEquals(0, closed(pages));
    assertEquals(4 * PAGE_BYTES, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("MEM-202: a request for nothing does not wait for a running eviction")
  void byteReliefOfNothingDoesNotWait() throws Exception {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final CountDownLatch closing = new CountDownLatch(1);
    final CountDownLatch mayClose = new CountDownLatch(1);
    final ClockPage slow = new ClockPage(0, closing, mayClose);
    cache.put(keyFor(0), slow);
    slow.clearHot();

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<Long> evicting = executor.submit(() -> cache.evictBytesUnderPressure(PAGE_BYTES));
      assertTrue(closing.await(10, TimeUnit.SECONDS), "the eviction is retiring its page");

      assertTimeoutPreemptively(Duration.ofSeconds(10), () -> assertEquals(0L, cache.evictBytesUnderPressure(0L)));
      assertFalse(evicting.isDone());

      mayClose.countDown();
      assertEquals(PAGE_BYTES, evicting.get(10, TimeUnit.SECONDS));
    } finally {
      mayClose.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  @DisplayName("MEM-202: byte relief leaves the cache's eviction open to other threads")
  void byteReliefReleasesTheEvictionLock() throws Exception {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 2);
    cool(pages);
    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<Long> elsewhere = executor.submit(() -> cache.evictBytesUnderPressure(PAGE_BYTES));
      assertEquals(PAGE_BYTES, elsewhere.get(10, TimeUnit.SECONDS));
    } finally {
      executor.shutdownNow();
    }
    assertEquals(2, closed(pages));
  }

  @Test
  @DisplayName("MEM-202: byte relief continues where the previous relief stopped")
  void byteReliefContinuesFromTheClockHand() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 8);
    cool(pages);
    final List<PageReference> clockOrder = new ArrayList<>(cache.asMap().keySet());

    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));
    final ClockPage first = pages[(int) clockOrder.get(0).getKey()];
    assertTrue(first.isClosed(), "the hand starts at the head of the clock");

    // A new cold page takes the freed place at the head of the clock. An eviction that started over
    // would take it at once; the hand has passed it and takes the page it stopped in front of.
    final ClockPage newcomer = new ClockPage(100);
    cache.put(clockOrder.get(0), newcomer);
    newcomer.clearHot();
    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));

    assertFalse(newcomer.isClosed(), "the hand does not return to a place it has passed in this revolution");
    assertTrue(pages[(int) clockOrder.get(1).getKey()].isClosed(), "the next page in clock order goes");
    assertEquals(2, closed(pages));
  }

  @Test
  @DisplayName("MEM-202: the hand wraps: a page it has passed is reached in the next revolution")
  void theClockHandWraps() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 4);
    cool(pages);
    final List<PageReference> clockOrder = new ArrayList<>(cache.asMap().keySet());
    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));
    final ClockPage newcomer = new ClockPage(100);
    cache.put(clockOrder.get(0), newcomer);
    newcomer.clearHot();

    assertEquals(4 * PAGE_BYTES, cache.evictBytesUnderPressure(4 * PAGE_BYTES));

    assertTrue(newcomer.isClosed(), "after the last page the hand starts the next revolution");
    assertEquals(4, closed(pages));
    assertEquals(0L, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("MEM-202: a guarded page is never evicted, and relief reports what it could free")
  void byteReliefSkipsGuardedPages() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 6);
    cool(pages);
    assertTrue(pages[1].acquireGuard());
    assertTrue(pages[4].acquireGuard());
    final int clearedBefore = pages[1].hotBitsCleared() + pages[4].hotBitsCleared();

    assertEquals(4 * PAGE_BYTES, cache.evictBytesUnderPressure(Long.MAX_VALUE));

    assertFalse(pages[1].isClosed());
    assertFalse(pages[4].isClosed());
    assertEquals(4, closed(pages));
    assertEquals(2 * PAGE_BYTES, cache.getCurrentWeightBytes());
    assertEquals(0L, cache.evictBytesUnderPressure(PAGE_BYTES), "only guarded pages are left");
    assertEquals(clearedBefore, pages[1].hotBitsCleared() + pages[4].hotBitsCleared(),
        "a guarded page keeps its hot bit");
    assertTrue(pages[1].isHot() && pages[4].isHot());
  }

  @Test
  @DisplayName("MEM-202: a recently used page is spared while a cold page covers the request")
  void byteReliefGivesARecentlyUsedPageASecondChance() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 8);
    for (int i = 0; i < pages.length; i += 2) {
      pages[i].clearHot();
    }

    assertEquals(4 * PAGE_BYTES, cache.evictBytesUnderPressure(4 * PAGE_BYTES));

    for (int i = 0; i < pages.length; i++) {
      assertEquals(i % 2 == 0, pages[i].isClosed(), "cold pages go, recently used pages stay: page " + i);
    }
  }

  @Test
  @DisplayName("MEM-202: a second chance lasts one visit of the hand")
  void aSparedPageGoesOnTheNextVisit() {
    // The clock order of three keys, taken from a cache that holds them all.
    final ShardedPageCache<ClockPage> reference = new ShardedPageCache<>(NO_CAP);
    fill(reference, 3);
    final List<PageReference> clockOrder = new ArrayList<>(reference.asMap().keySet());
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage spared = new ClockPage(clockOrder.get(0).getKey());
    final ClockPage cold = new ClockPage(clockOrder.get(1).getKey());
    cache.put(clockOrder.get(0), spared);
    cache.put(clockOrder.get(1), cold);
    cold.clearHot();

    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));
    assertTrue(cold.isClosed(), "the hand passes the recently used page and takes the cold one");
    assertFalse(spared.isClosed());

    // A cold page behind the spared one: the hand comes round to the spared page first.
    final ClockPage later = new ClockPage(clockOrder.get(2).getKey());
    cache.put(clockOrder.get(2), later);
    later.clearHot();
    assertEquals(List.of(clockOrder.get(0), clockOrder.get(2)), new ArrayList<>(cache.asMap().keySet()),
        "precondition: the spared page is ahead of the later one");

    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));

    assertTrue(spared.isClosed(), "it was not used since the hand spared it");
    assertFalse(later.isClosed());
  }

  @Test
  @DisplayName("MEM-108: pages that readers keep hot cannot starve the request")
  void byteReliefEvictsPagesThatAreHotOnEveryVisit() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 3);
    for (final ClockPage page : pages) {
      page.usedBetweenVisits();
    }

    assertEquals(PAGE_BYTES, cache.evictBytesUnderPressure(PAGE_BYTES));

    assertEquals(1, closed(pages), "one page covers the request, however hot the readers keep them");
    for (final ClockPage page : pages) {
      assertTrue(page.hotBitsCleared() <= 1, "every page gets its second chance once: " + page.hotBitsCleared());
    }
  }

  @Test
  @DisplayName("MEM-202: byte relief counts every entry it evicts, in a cache with no cap")
  void byteReliefCountsEveryEvictedEntry() {
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(NO_CAP);
    final ClockPage[] pages = fill(cache, 16);
    cool(pages);
    final long countedBefore = ShardedPageCache.getCacheEvictions();

    assertEquals(3 * PAGE_BYTES, cache.evictBytesUnderPressure(2 * PAGE_BYTES + 1));

    assertEquals(3, closed(pages));
    assertTrue(ShardedPageCache.getCacheEvictions() - countedBefore >= closed(pages),
        "every entry relief evicted has to be counted; the rest of the JVM shares the counter, so only "
            + "this test's own evictions bound it");
  }

  @Test
  @DisplayName("MEM-201: a cap is a maximum after every put, and a put evicts no more than its excess")
  void aCapIsAMaximum() {
    final long cap = 64 * PAGE_BYTES;
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(cap);
    final ClockPage[] pages = new ClockPage[200];
    for (int i = 0; i < pages.length; i++) {
      pages[i] = new ClockPage(i);
      cache.put(keyFor(i), pages[i]);
      assertTrue(cache.getCurrentWeightBytes() <= cap, "over the cap after put " + i);
    }

    assertEquals(cap, cache.getCurrentWeightBytes(), "a full cache stays full");
    assertEquals(pages.length - 64, closed(pages));
  }

  @Test
  @DisplayName("MEM-201: a cap is a maximum after every load")
  void aLoadOverTheCapEvicts() {
    final long cap = 4 * PAGE_BYTES;
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(cap);
    final ClockPage[] pages = new ClockPage[12];
    for (int i = 0; i < pages.length; i++) {
      pages[i] = new ClockPage(i);
      final ClockPage loaded = pages[i];
      assertSame(loaded, cache.getOrLoadAndGuard(keyFor(i), ignored -> loaded));
      assertFalse(loaded.isClosed(), "the page a load hands out is guarded");
      assertTrue(cache.getCurrentWeightBytes() <= cap, "over the cap after load " + i);
      loaded.releaseGuard();
    }

    assertEquals(cap, cache.getCurrentWeightBytes());
    assertEquals(pages.length - 4, closed(pages));
  }

  @Test
  @DisplayName("MEM-201: a page whose retirement fails under a cap is still evicted and the failure is counted")
  void aRetirementFailureUnderACapIsCounted() {
    final long frameBytes = 64L * 1024L;
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(frameBytes);
    FramePageStub.failingOnClose(1, frameBytes).cachedIn(cache);
    final long failuresBefore = ShardedPageCache.evictionRetirementFailureCount();

    // Guarded, so that the page whose retirement fails is the one that has to go.
    final FramePageStub added = FramePageStub.ofFrame(2, frameBytes).guarded().cachedIn(cache);

    assertEquals(failuresBefore + 1L, ShardedPageCache.evictionRetirementFailureCount());
    assertEquals(1L, cache.size(), "the page that could not be retired is gone from the cache all the same");
    assertFalse(added.isClosed());
    added.releaseGuard();
  }

  @Test
  @DisplayName("MEM-202: an eviction whose walk throws reports its own retirement failure, and the next one none")
  void anEvictionThatThrowsDoesNotChargeTheNextOne() {
    final long frameBytes = 64L * 1024L;

    // The clock visits the keys in the map's order; the failing retirement has to come first.
    final ShardedPageCache<CacheablePage> clockOrder = new ShardedPageCache<>(NO_CAP);
    FramePageStub.ofFrame(1, frameBytes).cachedIn(clockOrder);
    FramePageStub.ofFrame(2, frameBytes).cachedIn(clockOrder);
    final long firstVisited = clockOrder.asMap().keySet().iterator().next().getKey();

    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);
    FramePageStub.failingOnClose(firstVisited, frameBytes).cachedIn(cache);
    final long unreadableKey = firstVisited == 1L
        ? 2L
        : 1L;
    final FramePageStub unreadable =
        FramePageStub.ofFrame(unreadableKey, frameBytes).failingOnNextClockVisit().cachedIn(cache);
    final long failuresBefore = ShardedPageCache.evictionRetirementFailureCount();

    assertThrows(IllegalStateException.class, () -> cache.evictBytesUnderPressure(2 * frameBytes),
        "the walk ends at the page whose state it cannot read");
    assertEquals(failuresBefore + 1L, ShardedPageCache.evictionRetirementFailureCount(),
        "the eviction whose walk threw reports the retirement failure its own walk retained");

    assertEquals(frameBytes, cache.evictBytesUnderPressure(frameBytes), "the next eviction frees its request");
    assertTrue(unreadable.isClosed());
    assertEquals(failuresBefore + 1L, ShardedPageCache.evictionRetirementFailureCount(),
        "the next eviction is not charged the failure of the one that threw");
  }

  @Test
  @DisplayName("MEM-201: just over its cap, a put evicts a cold page and spares the recently used")
  void aPutOverTheCapSparesRecentlyUsedPages() {
    final long cap = 64 * PAGE_BYTES;
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(cap);
    final ClockPage[] pages = fill(cache, 64);
    final ClockPage cold = pages[37];
    cold.clearHot();

    final ClockPage added = new ClockPage(64);
    cache.put(keyFor(64), added);

    assertTrue(cold.isClosed(), "the one cold page is the victim, wherever the hand finds it");
    assertEquals(1, closed(pages));
    assertFalse(added.isClosed());
    assertEquals(cap, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("MEM-201: far over its cap, a put evicts in clock order whatever was recently used")
  void aPutFarOverTheCapIgnoresHotBits() {
    // The clock order of five keys, taken from a cache that holds them all.
    final ShardedPageCache<ClockPage> uncapped = new ShardedPageCache<>(NO_CAP);
    fill(uncapped, 5);
    final List<PageReference> clockOrder = new ArrayList<>(uncapped.asMap().keySet());
    final int head = (int) clockOrder.get(0).getKey();
    final int coldKey = head == 3
        ? 2
        : 3;

    // One page over a cap of four is a quarter over: more than the tenth that makes it severe.
    final long cap = 4 * PAGE_BYTES;
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(cap);
    final ClockPage[] pages = new ClockPage[5];
    for (int i = 0; i < 4; i++) {
      pages[i] = new ClockPage(i);
      cache.put(keyFor(i), pages[i]);
    }
    pages[coldKey].clearHot();
    pages[4] = new ClockPage(4);
    cache.put(keyFor(4), pages[4]);

    assertEquals(new ArrayList<>(uncapped.asMap().keySet()).subList(1, 5), new ArrayList<>(cache.asMap().keySet()),
        "precondition: both caches order the same keys the same way");
    assertTrue(pages[head].isClosed(), "the page at the head of the clock goes although it was just used");
    assertFalse(pages[coldKey].isClosed(), "severe eviction does not look for a cold page first");
    assertEquals(0, pages[head].hotBitsCleared(), "and gives no second chance");
    assertEquals(cap, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("MEM-201: guarded pages may hold a cache over its cap; it returns under it once they are released")
  void aCapNeverEvictsGuardedPages() {
    final long cap = 2 * PAGE_BYTES;
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(cap);
    final ClockPage[] pages = new ClockPage[4];
    for (int i = 0; i < pages.length; i++) {
      pages[i] = new ClockPage(i);
      assertTrue(pages[i].acquireGuard());
      cache.put(keyFor(i), pages[i]);
    }
    assertEquals(0, closed(pages));
    assertEquals(4 * PAGE_BYTES, cache.getCurrentWeightBytes(), "nothing can go while every page is guarded");

    for (final ClockPage page : pages) {
      page.releaseGuard();
    }
    final ClockPage added = new ClockPage(4);
    cache.put(keyFor(4), added);

    assertEquals(cap, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("MEM-201/MEM-202: concurrent budget evictions detach before their physical closes finish")
  void concurrentBudgetEvictionsCloseOutsideTheEvictionLock() throws Exception {
    final long cap = 64 * PAGE_BYTES;
    final ShardedPageCache<ClockPage> cache = new ShardedPageCache<>(cap);
    final CountDownLatch closing = new CountDownLatch(2);
    final CountDownLatch mayClose = new CountDownLatch(1);
    final ClockPage[] pages = new ClockPage[66];
    for (int i = 0; i < 64; i++) {
      pages[i] = new ClockPage(i, closing, mayClose);
      cache.put(keyFor(i), pages[i]);
    }
    pages[64] = new ClockPage(64, closing, mayClose);
    pages[65] = new ClockPage(65, closing, mayClose);

    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> first = executor.submit(() -> cache.put(keyFor(64), pages[64]));
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (closing.getCount() == 2 && System.nanoTime() - deadline < 0) {
        LockSupport.parkNanos(500_000);
      }
      assertEquals(1, closing.getCount(), "the first eviction reaches physical close");
      final Future<?> second = executor.submit(() -> cache.put(keyFor(65), pages[65]));
      assertTrue(closing.await(10, TimeUnit.SECONDS), "both evictions can close outside the eviction lock");
      assertEquals(cap, cache.getCurrentWeightBytes(), "detachment removes both excess charges before close");
      assertFalse(first.isDone());
      assertFalse(second.isDone());
      mayClose.countDown();
      first.get(10, TimeUnit.SECONDS);
      second.get(10, TimeUnit.SECONDS);
    } finally {
      mayClose.countDown();
      executor.shutdownNow();
    }

    assertEquals(cap, cache.getCurrentWeightBytes());
    assertEquals(2, closed(pages));
  }

  /** A weight-only page with a software hot bit and guards, hot once cached as a real page is. */
  private static final class ClockPage implements CacheablePage {
    private final long pageKey;
    private final CountDownLatch closing;
    private final CountDownLatch mayClose;
    private boolean hot;
    private boolean usedBetweenVisits;
    private int hotBitsCleared;
    private int guards;
    private boolean closed;
    private PageReference lastCacheKey;

    ClockPage(final long pageKey) {
      this(pageKey, null, null);
    }

    /**
     * A page whose teardown announces itself on {@code closing} and then waits for {@code mayClose}.
     */
    ClockPage(final long pageKey, final CountDownLatch closing, final CountDownLatch mayClose) {
      this.pageKey = pageKey;
      this.closing = closing;
      this.mayClose = mayClose;
    }

    /** Readers touch this page again after every visit of the clock hand. */
    synchronized void usedBetweenVisits() {
      usedBetweenVisits = true;
      hot = true;
    }

    synchronized int hotBitsCleared() {
      return hotBitsCleared;
    }

    @Override
    public long getActualMemorySize() {
      return PAGE_BYTES;
    }

    @Override
    public synchronized void markAccessed() {
      hot = true;
    }

    @Override
    public synchronized boolean isHot() {
      return hot;
    }

    @Override
    public synchronized void clearHot() {
      if (hot) {
        hotBitsCleared++;
      }
      hot = usedBetweenVisits;
    }

    @Override
    public synchronized boolean acquireGuard() {
      if (closed) {
        return false;
      }
      guards++;
      hot = true;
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
      // Teardown happens in close().
    }

    @Override
    public void close() {
      if (closing != null) {
        closing.countDown();
        try {
          if (!mayClose.await(30, TimeUnit.SECONDS)) {
            throw new AssertionError("timed out waiting to finish the blocked teardown");
          }
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError("teardown interrupted", e);
        }
      }
      synchronized (this) {
        closed = true;
      }
    }

    @Override
    public void incrementVersion() {
      // No version-dependent readers in these tests.
    }

    @Override
    public long getPageKey() {
      return pageKey;
    }

    @Override
    public synchronized PageReference lastCacheKey() {
      return lastCacheKey;
    }

    @Override
    public synchronized void setLastCacheKey(final PageReference cacheKey) {
      lastCacheKey = cacheKey;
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
