/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What {@link ShardedPageCache#removePage(CacheablePage)} may hand to a caller that wants a cached
 * page private, while the cache is detaching pages of its own.
 *
 * <p>
 * MEM-202 splits a detachment in two: the mapping and the charge go under the lock that serializes
 * the cache's detachments, the physical close only after that lock is released, because the close
 * takes the page's monitor and the monitor of its region table. That leaves a window in which the
 * page is no longer mapped and not yet closed, and a thread asking for exactly that page —
 * {@code AbstractHOTIndexWriter}'s copy-on-write, taking a leaf out of the cache for the
 * transaction-intent log — reads "no mapping" as "mine now". The oracle is that writer's contract:
 * a guard acquired after the eviction's zero-count observation cannot prevent retirement, so
 * removal must either transfer ownership or leave the caller able to see that the page is dead. The
 * page state that says so is the orphan bit, so the detach MUST publish it before it releases the
 * lock. Without that, the writer serializes a page whose frame the deferred close frees underneath
 * the log that now owns it; the symptom in CI was
 * {@code HOTLeafWriterGuardTest.abstractIndexWriterRejectsLateGuardEvictionAndReloadsByIdentity}
 * copying the retired leaf instead of reloading, which it loses only when it wins the lock handoff.
 * </p>
 *
 * <p>
 * Relief is not the only detachment that defers its close, so each case below drives a different
 * one of the cache's two deferral paths: clock eviction, and the put that displaces the page
 * already mapped under a key. The last case pins the other half of the contract — a page
 * {@code removePage} takes out of a live mapping is handed over alive — so the invariant cannot be
 * met by orphaning every page that leaves.
 * </p>
 */
@Timeout(60)
final class DetachedPageOrphanHandoffTest {

  private static final long PAGE_BYTES = 1024L;
  private static final long NO_CAP = 0L;
  private static final long WAIT_SECONDS = 20L;

  private static PageReference keyFor(final long key) {
    return new PageReference().setKey(key).setDatabaseId(1).setResourceId(1);
  }

  @Test
  @DisplayName("MEM-202: a page relief detached is orphaned before removePage can claim it")
  void reliefOrphansADetachedPageBeforeItReleasesTheEvictionLock() throws Exception {
    final ShardedPageCache<GapPage> cache = new ShardedPageCache<>(NO_CAP);
    final GapPage evicted = new GapPage(1L);
    final GapPage guarded = new GapPage(2L);
    cache.put(keyFor(1L), evicted);
    cache.put(keyFor(2L), guarded);
    evicted.clearHot();
    guarded.clearHot();
    // A guarded second entry is never an eviction candidate, so relief takes `evicted` and the map
    // stays non-empty — the state in which removePage really consults the eviction lock.
    assertTrue(guarded.acquireGuard());
    evicted.announceTeardownAndWait();

    final ExecutorService threads = Executors.newSingleThreadExecutor();
    try {
      final Future<Long> relief = threads.submit(() -> cache.evictBytesUnderPressure(PAGE_BYTES));
      assertTrue(evicted.awaitTeardown(WAIT_SECONDS, TimeUnit.SECONDS),
          "relief must reach the retirement it defers past the eviction lock");

      assertNull(cache.get(keyFor(1L)), "the mapping is gone once the deferred retirement begins");
      assertFalse(evicted.isClosedState(), "the teardown this test holds open has not run yet");
      cache.removePage(evicted);
      assertTrue(evicted.isOrphanedState(),
          "a page relief detached must be orphaned by the time removePage reports no mapping");

      evicted.allowTeardown();
      assertEquals(PAGE_BYTES, relief.get(WAIT_SECONDS, TimeUnit.SECONDS).longValue());
      assertTrue(evicted.isClosedState(), "relief must close every page it detached before returning");
      assertFalse(guarded.isOrphanedState(), "a guarded entry is never evicted");
      assertSame(guarded, cache.get(keyFor(2L)));
    } finally {
      evicted.allowTeardown();
      threads.shutdownNow();
      guarded.releaseGuard();
      cache.clear();
    }
  }

  @Test
  @DisplayName("MEM-202: a page a displacing put detached is orphaned before removePage can claim it")
  void aDisplacingPutOrphansTheOldPageBeforeItReleasesTheMapping() throws Exception {
    final ShardedPageCache<GapPage> cache = new ShardedPageCache<>(NO_CAP);
    final PageReference key = keyFor(4L);
    final GapPage displaced = new GapPage(4L);
    final GapPage replacement = new GapPage(5L);
    cache.put(key, displaced);
    displaced.announceTeardownAndWait();

    final ExecutorService threads = Executors.newSingleThreadExecutor();
    try {
      final Future<?> put = threads.submit(() -> cache.put(key, replacement));
      assertTrue(displaced.awaitTeardown(WAIT_SECONDS, TimeUnit.SECONDS),
          "the put must reach the retirement it defers past its map compute");

      assertSame(replacement, cache.get(key), "the put owns the key now");
      assertFalse(displaced.isClosedState(), "the teardown this test holds open has not run yet");
      cache.removePage(displaced);
      assertTrue(displaced.isOrphanedState(),
          "a page a put displaced must be orphaned by the time removePage reports no mapping");

      displaced.allowTeardown();
      put.get(WAIT_SECONDS, TimeUnit.SECONDS);
      assertTrue(displaced.isClosedState(), "the put must close the page it displaced");
      assertFalse(replacement.isOrphanedState(), "the page it published is alive");
    } finally {
      displaced.allowTeardown();
      threads.shutdownNow();
      cache.clear();
    }
  }

  @Test
  @DisplayName("removePage hands a mapped page over alive: the caller, not the cache, owns it")
  void removePageTransfersOwnershipWithoutOrphaningThePage() {
    final ShardedPageCache<GapPage> cache = new ShardedPageCache<>(NO_CAP);
    final GapPage page = new GapPage(3L);
    cache.put(keyFor(3L), page);

    cache.removePage(page);

    assertNull(cache.get(keyFor(3L)), "exact removal takes the mapping out");
    assertFalse(page.isOrphanedState(), "the caller keeps a live page; only retirement orphans one");
    assertFalse(page.isClosedState());
    assertTrue(page.acquireGuard(), "a transferred page must still be guardable by its new owner");
    page.releaseGuard();
  }

  /**
   * A {@link CacheablePage} double that follows the documented lifecycle: {@code markOrphaned()}
   * marks only, {@code close()} tears down an unguarded page and otherwise defers to the last
   * {@code releaseGuard()}, and no guard is handed out once either happened.
   *
   * <p>
   * The park sits at the ENTRY of {@link #retire()}, ahead of the interface default's own
   * {@code markOrphaned()}. {@code retire()} is the first thing the cache calls on a page it detached
   * once it has released the lock, so an orphan bit seen while this page is parked can only have been
   * published by the detachment. Parking in {@code close()} instead would put the default's mark
   * before the observation, and the assertions below would hold with no early mark at all.
   * </p>
   */
  private static final class GapPage implements CacheablePage {
    private final long pageKey;
    private final AtomicInteger guards = new AtomicInteger();
    private final CountDownLatch inTeardown = new CountDownLatch(1);
    private final CountDownLatch mayTearDown = new CountDownLatch(1);
    private volatile boolean park;
    private volatile boolean hot;
    private volatile boolean orphaned;
    private volatile boolean closed;

    GapPage(final long pageKey) {
      this.pageKey = pageKey;
    }

    /** Park the next deferred retirement of this page until {@link #allowTeardown()}. */
    void announceTeardownAndWait() {
      park = true;
    }

    boolean awaitTeardown(final long timeout, final TimeUnit unit) throws InterruptedException {
      return inTeardown.await(timeout, unit);
    }

    void allowTeardown() {
      mayTearDown.countDown();
    }

    boolean isOrphanedState() {
      return orphaned;
    }

    boolean isClosedState() {
      return closed;
    }

    @Override
    public long getActualMemorySize() {
      return PAGE_BYTES;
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
    public boolean acquireGuard() {
      if (closed || orphaned) {
        return false;
      }
      guards.incrementAndGet();
      if (closed || orphaned) {
        guards.decrementAndGet();
        return false;
      }
      return true;
    }

    @Override
    public void releaseGuard() {
      final int remaining = guards.decrementAndGet();
      if (remaining < 0) {
        throw new IllegalStateException("guard underflow for page " + pageKey);
      }
      if (remaining == 0 && orphaned) {
        closed = true;
      }
    }

    @Override
    public int getGuardCount() {
      return guards.get();
    }

    @Override
    public boolean isClosed() {
      return closed;
    }

    @Override
    public void markOrphaned() {
      orphaned = true;
    }

    @Override
    public void retire() {
      holdIfRequested();
      CacheablePage.super.retire();
    }

    @Override
    public void close() {
      orphaned = true;
      if (guards.get() == 0) {
        closed = true;
      }
    }

    /** Hold this page's deferred retirement open once, so the main thread can observe the window. */
    private void holdIfRequested() {
      if (!park) {
        return;
      }
      park = false;
      inTeardown.countDown();
      try {
        if (!mayTearDown.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
          throw new AssertionError("timed out holding the deferred retirement of page " + pageKey);
        }
      } catch (final InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError("interrupted holding the deferred retirement of page " + pageKey, interrupted);
      }
    }

    @Override
    public void incrementVersion() {
      // No version-dependent readers in this test.
    }

    @Override
    public long getPageKey() {
      return pageKey;
    }

    @Override
    public int getRevision() {
      return 0;
    }

    @Override
    public IndexType getIndexType() {
      return IndexType.DOCUMENT;
    }
  }
}
