/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page load against the allocator's relief (MEM-202). A load allocates frames; when the allocator
 * refuses one, the pressure listener evicts from the caches on the loading thread, also from the
 * cache the page is being loaded into. That relief, and the relief other threads run meanwhile,
 * must leave the cache whole: no mapping lost, no charge without a mapping, nobody waiting for the
 * load.
 */
@Timeout(60)
final class ShardedPageCacheLoadReliefTest {

  private static final long FRAME_BYTES = 65_536L;
  private static final long NO_CAP = 0L;
  private static final long WAIT_SECONDS = 20L;

  /** The key of the page that is cached before the load starts. */
  private static final PageReference RESIDENT_KEY =
      new PageReference().setDatabaseId(1).setResourceId(1).setLogKey(0).setKey(31);
  /**
   * The key of the page that is loaded. It is a different key with the same hash code as
   * {@link #RESIDENT_KEY}, so that both are neighbours wherever a hash table puts them.
   */
  private static final PageReference LOADED_KEY =
      new PageReference().setDatabaseId(1).setResourceId(1).setLogKey(1).setKey(0);

  private static ShardedPageCache<CacheablePage> cacheWithResident(final FramePageStub resident) {
    assertEquals(RESIDENT_KEY.hashCode(), LOADED_KEY.hashCode(), "the two keys must collide");
    assertNotEquals(RESIDENT_KEY, LOADED_KEY, "the two keys must differ");
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);
    cache.put(RESIDENT_KEY, resident);
    return cache;
  }

  private static void assertHoldsOnly(final ShardedPageCache<CacheablePage> cache, final PageReference key,
      final FramePageStub page) {
    assertSame(page, cache.get(key), "the page must be found under its key");
    assertEquals(1, cache.asMap().size(), "the cache must hold this page and no other");
    assertEquals(FRAME_BYTES, cache.getCurrentWeightBytes(), "the cache must be charged for this page alone");
    assertFalse(page.isClosed());
  }

  @Test
  @DisplayName("MEM-202: byte relief requested by a load evicts from the loading cache and keeps the loaded page")
  void byteReliefOfALoadKeepsTheLoadedPage() {
    final FramePageStub resident = FramePageStub.ofFrame(1, FRAME_BYTES);
    final FramePageStub loaded = FramePageStub.ofFrame(2, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = cacheWithResident(resident);

    final CacheablePage guarded = cache.getOrLoadAndGuard(LOADED_KEY, _ -> {
      assertEquals(FRAME_BYTES, cache.evictBytesUnderPressure(FRAME_BYTES), "the load's relief frees the resident");
      return loaded;
    });

    assertSame(loaded, guarded);
    assertEquals(1, loaded.getGuardCount(), "the loaded page is handed out guarded once");
    assertTrue(resident.isClosed(), "the resident page was evicted for the load");
    assertNull(cache.get(RESIDENT_KEY));
    assertHoldsOnly(cache, LOADED_KEY, loaded);
  }

  @Test
  @DisplayName("MEM-103: slot relief requested by a load evicts from the loading cache and keeps the loaded page")
  void slotReliefOfALoadKeepsTheLoadedPage() {
    final FramePageStub resident = FramePageStub.ofFrame(1, FRAME_BYTES);
    final FramePageStub loaded = FramePageStub.ofFrame(2, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = cacheWithResident(resident);
    final int frameClass = FrameSlotAllocator.indexForSize(FRAME_BYTES);

    final CacheablePage guarded = cache.getOrLoadAndGuard(LOADED_KEY, _ -> {
      assertTrue(cache.evictOneFrameOfClass(frameClass), "the load's relief frees the resident's slot");
      return loaded;
    });

    assertSame(loaded, guarded);
    assertTrue(resident.isClosed(), "the resident page was evicted for the load");
    assertNull(cache.get(RESIDENT_KEY));
    assertHoldsOnly(cache, LOADED_KEY, loaded);
  }

  @Test
  @DisplayName("MEM-202: relief that reaches a neighbour of a key being loaded does not wait for the load")
  void reliefDoesNotWaitForARunningLoad() throws Exception {
    final FramePageStub resident = FramePageStub.ofFrame(1, FRAME_BYTES);
    final FramePageStub loaded = FramePageStub.ofFrame(2, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = cacheWithResident(resident);
    final CountDownLatch loadRunning = new CountDownLatch(1);
    final CountDownLatch otherReliefDone = new CountDownLatch(1);
    final ExecutorService threads = Executors.newFixedThreadPool(2, runnable -> {
      final Thread thread = new Thread(runnable, "load-relief-test");
      thread.setDaemon(true);
      return thread;
    });
    try {
      final Future<CacheablePage> load = threads.submit(() -> cache.getOrLoadAndGuard(LOADED_KEY, _ -> {
        loadRunning.countDown();
        try {
          assertTrue(otherReliefDone.await(WAIT_SECONDS, TimeUnit.SECONDS), "the other thread's relief must finish");
        } catch (final InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(interrupted);
        }
        // This load's own refused allocation; the resident is gone, so there is nothing left to free.
        assertEquals(0L, cache.evictBytesUnderPressure(FRAME_BYTES));
        return loaded;
      }));
      assertTrue(loadRunning.await(WAIT_SECONDS, TimeUnit.SECONDS));

      final Future<Long> otherRelief = threads.submit(() -> cache.evictBytesUnderPressure(FRAME_BYTES));
      assertEquals(FRAME_BYTES, otherRelief.get(WAIT_SECONDS, TimeUnit.SECONDS),
          "relief by another thread evicts the resident while the load is running");
      otherReliefDone.countDown();

      assertSame(loaded, load.get(WAIT_SECONDS, TimeUnit.SECONDS));
    } finally {
      otherReliefDone.countDown();
      threads.shutdownNow();
    }
    assertTrue(resident.isClosed());
    assertHoldsOnly(cache, LOADED_KEY, loaded);
  }

  @Test
  @DisplayName("A key that several threads ask for is loaded once, and every thread gets that page guarded")
  void aKeyIsLoadedOnce() throws Exception {
    final FramePageStub loaded = FramePageStub.ofFrame(2, FRAME_BYTES);
    final FramePageStub neverLoaded = FramePageStub.ofFrame(3, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);
    final AtomicInteger loads = new AtomicInteger();
    final CountDownLatch firstLoadRunning = new CountDownLatch(1);
    final CountDownLatch finishFirstLoad = new CountDownLatch(1);
    final CacheablePage[] results = new CacheablePage[2];
    final Thread first = new Thread(() -> results[0] = cache.getOrLoadAndGuard(LOADED_KEY, _ -> {
      loads.incrementAndGet();
      firstLoadRunning.countDown();
      try {
        finishFirstLoad.await(WAIT_SECONDS, TimeUnit.SECONDS);
      } catch (final InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
      return loaded;
    }), "first-loader");
    final Thread second = new Thread(() -> results[1] = cache.getOrLoadAndGuard(LOADED_KEY, _ -> {
      loads.incrementAndGet();
      return neverLoaded;
    }), "second-loader");
    first.setDaemon(true);
    second.setDaemon(true);
    try {
      first.start();
      assertTrue(firstLoadRunning.await(WAIT_SECONDS, TimeUnit.SECONDS));
      second.start();
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
      // Parked on the key's load lock.
      while (second.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
        Thread.onSpinWait();
      }
      assertEquals(Thread.State.WAITING, second.getState(), "the second thread waits for the running load");
    } finally {
      finishFirstLoad.countDown();
    }
    first.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    second.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));

    assertEquals(1, loads.get(), "the key is loaded once");
    assertSame(loaded, results[0]);
    assertSame(loaded, results[1]);
    assertEquals(2, loaded.getGuardCount(), "each thread holds its own guard");
    assertHoldsOnly(cache, LOADED_KEY, loaded);
  }

  @Test
  @DisplayName("A live page published under the key while the load ran wins, and the loaded page is retired")
  void aPagePublishedDuringTheLoadWins() {
    final FramePageStub published = FramePageStub.ofFrame(1, FRAME_BYTES);
    final FramePageStub loaded = FramePageStub.ofFrame(2, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);

    final CacheablePage guarded = cache.getOrLoadAndGuard(LOADED_KEY, key -> {
      cache.put(key, published);
      return loaded;
    });

    assertSame(published, guarded);
    assertEquals(1, published.getGuardCount(), "the published page is handed out guarded once");
    assertTrue(loaded.isClosed(), "the loaded page lost and nothing else owns it");
    assertEquals(0, loaded.getGuardCount());
    assertHoldsOnly(cache, LOADED_KEY, published);
  }

  @Test
  @DisplayName("A page that is published under the key while its own load ran stays cached and open")
  void aLoadedPagePublishedDuringItsLoadStaysOpen() {
    final FramePageStub loaded = FramePageStub.ofFrame(2, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);

    final CacheablePage guarded = cache.getOrLoadAndGuard(LOADED_KEY, key -> {
      cache.put(key, loaded);
      return loaded;
    });

    assertSame(loaded, guarded);
    assertEquals(1, loaded.getGuardCount(), "the page is handed out guarded once");
    assertHoldsOnly(cache, LOADED_KEY, loaded);
  }

  @Test
  @DisplayName("A load that cannot retire its losing page hands out no guard on the page that won")
  void aLoadThatCannotRetireItsLoserLeavesTheWinnerEvictable() {
    final FramePageStub published = FramePageStub.ofFrame(1, FRAME_BYTES);
    final FramePageStub loser = FramePageStub.failingOnClose(2, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);

    final IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> cache.getOrLoadAndGuard(LOADED_KEY, key -> {
          cache.put(key, published);
          return loser;
        }));

    assertTrue(thrown.getMessage().contains("page 2"), thrown.getMessage());
    assertEquals(0, published.getGuardCount(), "no caller received the winner, so this call must hold no guard on it");
    assertSame(published, cache.get(LOADED_KEY), "the winner stays the mapping");
    assertEquals(FRAME_BYTES, cache.evictBytesUnderPressure(FRAME_BYTES), "the winner must stay evictable");
    assertTrue(published.isClosed());
    assertEquals(0L, cache.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("A loaded page that cannot be guarded is retired, and its retirement failure reaches the caller")
  void aLoadedPageThatCannotBeGuardedIsRetired() {
    final FramePageStub unguardable = FramePageStub.failingOnClose(2, FRAME_BYTES).refusingGuards();
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);

    final IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> cache.getOrLoadAndGuard(LOADED_KEY, _ -> unguardable));

    assertTrue(thrown.getMessage().contains("page 2"), thrown.getMessage());
    assertNull(cache.get(LOADED_KEY), "a page that could not be guarded is never published");
    assertEquals(0L, cache.getCurrentWeightBytes(), "and is never charged");
    assertEquals(0, unguardable.getGuardCount());
  }

  @Test
  @DisplayName("A load that fails leaves nothing behind, and the key can be loaded again from any thread")
  void aFailedLoadLeavesNothingBehind() throws Exception {
    final FramePageStub loaded = FramePageStub.ofFrame(2, FRAME_BYTES);
    final ShardedPageCache<CacheablePage> cache = new ShardedPageCache<>(NO_CAP);
    final IllegalStateException readFailure = new IllegalStateException("injected read failure");

    final IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> cache.getOrLoadAndGuard(LOADED_KEY, _ -> {
          throw readFailure;
        }));

    assertSame(readFailure, thrown);
    assertNull(cache.get(LOADED_KEY));
    assertEquals(0L, cache.getCurrentWeightBytes());
    final ExecutorService otherThread = Executors.newSingleThreadExecutor(runnable -> {
      final Thread thread = new Thread(runnable, "load-after-failure");
      thread.setDaemon(true);
      return thread;
    });
    try {
      assertSame(loaded, otherThread.submit(() -> cache.getOrLoadAndGuard(LOADED_KEY, _ -> loaded))
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS));
    } finally {
      otherThread.shutdownNow();
    }
    assertHoldsOnly(cache, LOADED_KEY, loaded);
  }
}
