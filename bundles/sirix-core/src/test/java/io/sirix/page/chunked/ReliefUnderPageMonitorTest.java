/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.chunked;

import io.sirix.JsonTestHelper;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.ShardedPageCache;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.chunked.ChunkedPageGenerator.Body;
import io.sirix.page.chunked.ChunkedPageGenerator.Hash;
import io.sirix.page.chunked.ChunkedPageGenerator.Names;
import io.sirix.page.chunked.ChunkedPageGenerator.ParentKeys;
import io.sirix.page.chunked.ChunkedPageGenerator.PathKeys;
import io.sirix.page.chunked.ChunkedPageGenerator.Recipe;
import io.sirix.page.chunked.ChunkedPageGenerator.Shape;
import io.sirix.page.chunked.ChunkedPageGenerator.Sizes;
import io.sirix.page.chunked.ChunkedPageGenerator.Values;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

@DisplayName("Relief and admission under a page's monitor")
final class ReliefUnderPageMonitorTest {

  private static final long NO_CAP = 0L;

  /** Chunk target at which 65 small records are framed into more than one chunk. */
  private static final int TARGET_CHUNK_BYTES = 64;

  /** Generous beside every operation here, which touches one cached page. */
  private static final long BOUND_SECONDS = 20L;

  private static final long POLL_NANOS = 500_000L;

  private static final Recipe CHUNKED = new Recipe(Body.TEMPLATED, Hash.NONE_ZERO, ParentKeys.SEQUENTIAL,
      PathKeys.SINGLE, Values.NUMBERS, Names.ONE, Shape.DENSE, Sizes.SMALL, 65, false);

  private boolean previouslyEnabled;
  private int previousTarget;

  @BeforeEach
  void setUp() {
    Allocators.getInstance().init(2L * 1024 * 1024 * 1024);
    previouslyEnabled = ChunkedBodyConfig.setEnabledForTesting(false);
    previousTarget = ChunkedBodyConfig.targetChunkBytes();
    ChunkedBodyConfig.setTargetChunkBytesForTesting(TARGET_CHUNK_BYTES);
  }

  @AfterEach
  void tearDown() {
    ChunkedBodyConfig.setEnabledForTesting(previouslyEnabled);
    ChunkedBodyConfig.setTargetChunkBytesForTesting(previousTarget);
  }

  private static PageReference keyFor(final long key) {
    return new PageReference().setKey(key).setDatabaseId(0).setResourceId(0);
  }

  private static KeyValueLeafPage lazilyLoadedRecordPage() {
    final ResourceConfiguration config = new ResourceConfiguration.Builder(JsonTestHelper.RESOURCE).build();
    final MemorySegment wire = ChunkedPageHarness.serializeChunked(config, CHUNKED);
    return ChunkedPageHarness.deserializeLazily(config, wire);
  }

  /** The bytes of every frame the allocator has handed out and not taken back. */
  private static long liveFrameBytes(final FrameSlotAllocator frames) {
    long bytes = 0L;
    for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
      bytes += frames.liveSlotCount(classIdx) * FrameSlotAllocator.SIZE_CLASSES[classIdx];
    }
    return bytes;
  }

  private static final class MonitorHolder {
    private final CountDownLatch holding = new CountDownLatch(1);
    private final CountDownLatch relieve = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CompletableFuture<Long> served = new CompletableFuture<>();
    private final ExecutorService thread = Executors.newSingleThreadExecutor();

    MonitorHolder(final Object monitor, final ShardedPageCache<KeyValueLeafPage> cache) throws InterruptedException {
      thread.submit(() -> {
        synchronized (monitor) {
          holding.countDown();
          try {
            assertTrue(relieve.await(BOUND_SECONDS * 2L, TimeUnit.SECONDS));
            final long freed = cache.evictBytesUnderPressure(1L);
            cache.evictOneFrameOfClass(0);
            served.complete(freed);
            assertTrue(release.await(BOUND_SECONDS * 2L, TimeUnit.SECONDS));
          } catch (final Throwable failure) {
            served.completeExceptionally(failure);
          }
        }
      });
      assertTrue(holding.await(BOUND_SECONDS, TimeUnit.SECONDS));
    }

    void assertReliefReturns() throws Exception {
      relieve.countDown();
      served.get(BOUND_SECONDS, TimeUnit.SECONDS);
    }

    void releaseMonitor() {
      relieve.countDown();
      release.countDown();
      thread.shutdown();
    }
  }

  private static void awaitDetached(final BooleanSupplier detached, final String what) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(BOUND_SECONDS);
    while (System.nanoTime() - deadline < 0L) {
      if (detached.getAsBoolean()) {
        return;
      }
      LockSupport.parkNanos(POLL_NANOS);
    }
    throw new AssertionError("MEM-202: " + what + " closed the page it detached before leaving the cache's locks");
  }

  @Test
  @DisplayName("MEM-202: byte relief detaches a page before its close waits for the page's monitor")
  void byteReliefDetachesBeforeItsCloseWaits() throws Exception {
    final FrameSlotAllocator frames = FrameSlotAllocator.getInstance();
    final long frameBytesBefore = liveFrameBytes(frames);
    final KeyValueLeafPage page = lazilyLoadedRecordPage();
    try {
      final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final PageReference key = keyFor(1);
      cache.put(key, page);
      assertNotNull(page.getRegionTable(), "the fixture must cache a record page that owns a region table");
      final long charged = cache.getCurrentFrameBytes();
      assertTrue(charged > 0L, "charged for the frames it holds, or the comparison below is vacuous");

      final ExecutorService evictor = Executors.newSingleThreadExecutor();
      try {
        final MonitorHolder held = new MonitorHolder(page, cache);
        final Future<Long> relief;
        try {
          relief = evictor.submit(() -> cache.evictBytesUnderPressure(1L));
          awaitDetached(() -> cache.get(key) == null, "byte relief");
          assertEquals(0L, cache.getCurrentFrameBytes(), "the charge goes with the mapping");
          held.assertReliefReturns();
        } finally {
          held.releaseMonitor();
        }
        assertEquals(charged, relief.get(BOUND_SECONDS, TimeUnit.SECONDS),
            "relief reports the frame bytes charged for what it evicted");
      } finally {
        evictor.shutdownNow();
      }
      assertTrue(page.isClosed(), "the page is closed once its monitor is free");
      assertEquals(frameBytesBefore, liveFrameBytes(frames), "and the frames it held are back with the allocator");
    } finally {
      page.close();
    }
  }

  @Test
  @DisplayName("MEM-202: slot relief detaches a page before its close waits for the page's monitor")
  void slotReliefDetachesBeforeItsCloseWaits() throws Exception {
    final FrameSlotAllocator frames = FrameSlotAllocator.getInstance();
    final long frameBytesBefore = liveFrameBytes(frames);
    final KeyValueLeafPage page = lazilyLoadedRecordPage();
    try {
      final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final PageReference key = keyFor(1);
      cache.put(key, page);
      assertTrue(cache.getCurrentFrameBytes() > 0L, "the fixture must cache a page holding frames");

      final ExecutorService evictor = Executors.newSingleThreadExecutor();
      try {
        final MonitorHolder held = new MonitorHolder(page, cache);
        final Future<Integer> relief;
        try {
          // The class the page's frames answer for is whichever reports a slot freed; a class the
          // page holds nothing of simply finds no candidate.
          relief = evictor.submit(() -> {
            for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
              if (cache.evictOneFrameOfClass(classIdx)) {
                return classIdx;
              }
            }
            return -1;
          });
          awaitDetached(() -> cache.get(key) == null, "slot relief");
          assertEquals(0L, cache.getCurrentFrameBytes(), "the charge goes with the mapping");
          held.assertReliefReturns();
        } finally {
          held.releaseMonitor();
        }
        assertTrue(relief.get(BOUND_SECONDS, TimeUnit.SECONDS) >= 0, "one size class must report its slot freed");
      } finally {
        evictor.shutdownNow();
      }
      assertTrue(page.isClosed(), "the page is closed once its monitor is free");
      assertEquals(frameBytesBefore, liveFrameBytes(frames), "and the frames it held are back with the allocator");
    } finally {
      page.close();
    }
  }

  @Test
  @DisplayName("MEM-202: a displacing put detaches the old page before its close waits for its monitor")
  void aDisplacingPutDetachesBeforeItsCloseWaits() throws Exception {
    final KeyValueLeafPage displaced = lazilyLoadedRecordPage();
    final KeyValueLeafPage admitted = lazilyLoadedRecordPage();
    try {
      final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      final PageReference key = keyFor(1);
      cache.put(key, displaced);
      assertSame(displaced, cache.get(key), "the page the put below displaces");

      final ExecutorService admitting = Executors.newSingleThreadExecutor();
      try {
        final MonitorHolder held = new MonitorHolder(displaced, cache);
        final Future<?> put;
        try {
          put = admitting.submit(() -> {
            cache.put(key, admitted);
            return null;
          });
          awaitDetached(() -> cache.get(key) == admitted, "a displacing put");
          held.assertReliefReturns();
        } finally {
          held.releaseMonitor();
        }
        put.get(BOUND_SECONDS, TimeUnit.SECONDS);
      } finally {
        admitting.shutdownNow();
      }
      assertTrue(displaced.isClosed(), "the displaced page is closed once its monitor is free");
      assertNull(cache.get(key), "and the page admitted in its place went to the relieving thread");
      assertEquals(0L, cache.getCurrentFrameBytes(), "so the cache holds no frame of either");
    } finally {
      admitted.close();
      displaced.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void guardedAdmissionWaitsForThePageOutsideItsMapBin(final boolean racingWinner) throws Exception {
    final KeyValueLeafPage resident = lazilyLoadedRecordPage();
    final KeyValueLeafPage loaded = lazilyLoadedRecordPage();
    final KeyValueLeafPage winner = racingWinner
        ? lazilyLoadedRecordPage()
        : loaded;
    final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(0);
    final PageReference residentKey = new PageReference().setDatabaseId(1).setResourceId(1).setLogKey(0).setKey(31);
    final PageReference loadedKey = new PageReference().setDatabaseId(1).setResourceId(1).setLogKey(1).setKey(0);
    assertEquals(residentKey.hashCode(), loadedKey.hashCode());
    cache.put(residentKey, resident);
    final AtomicReference<Thread> loadingThread = new AtomicReference<>();
    final ExecutorService loading = Executors.newSingleThreadExecutor(task -> {
      final Thread thread = new Thread(task);
      loadingThread.set(thread);
      return thread;
    });
    final ExecutorService relieving = Executors.newSingleThreadExecutor();
    try {
      final Future<KeyValueLeafPage> result;
      synchronized (winner) {
        result = loading.submit(() -> cache.getOrLoadAndGuard(loadedKey, ignored -> {
          if (racingWinner) {
            cache.put(loadedKey, winner);
          }
          return loaded;
        }));
        awaitDetached(() -> loadingThread.get() != null && loadingThread.get().getState() == Thread.State.BLOCKED,
            "guard acquisition must reach the held page monitor");
        final Future<Long> relief = relieving.submit(() -> cache.evictBytesUnderPressure(1));
        assertTrue(relief.get(BOUND_SECONDS, TimeUnit.SECONDS) > 0);
      }
      assertSame(winner, result.get(BOUND_SECONDS, TimeUnit.SECONDS));
      winner.releaseGuard();
      assertEquals(0, winner.getGuardCount());
    } finally {
      loading.shutdownNow();
      relieving.shutdownNow();
      cache.clear();
      resident.close();
      loaded.close();
      winner.close();
    }
  }

}
