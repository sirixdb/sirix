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
import io.sirix.page.pax.RegionTable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-202 — the pressure listener runs on whatever thread the allocator refused, so relief must not
 * wait for a lock a thread requesting a frame can hold. A region table hands out its payloads from
 * under its own monitor, so a thread materializing a region holds that monitor across its allocator
 * request: if anything the cache does while relieving or admitting took that monitor, the two
 * orders would be opposite and the threads would wait for each other for ever.
 *
 * <p>
 * Each test pins the table from a second thread exactly as a scanning reader does —
 * {@code tryRetain} without a page guard — and holds its monitor there. The page's own teardown
 * therefore never needs the monitor (it is not the last owner), so a wait can only come from the
 * cache reading page state. What byte relief reports is checked against MEM-202's clause: the bytes
 * it reports freed are the frame bytes charged for the entries it evicted, the amount by which the
 * cache's frame bytes drop.
 */
@DisplayName("Relief and admission under a region table's monitor")
final class ReliefUnderRegionTableMonitorTest {

  private static final long NO_CAP = 0L;

  /** Chunk target at which 65 small records are framed into more than one chunk. */
  private static final int TARGET_CHUNK_BYTES = 64;

  /** Generous beside every operation here, which touches one cached page. */
  private static final long BOUND_SECONDS = 20L;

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

  /**
   * Run {@code operation} on another thread while a second owner of {@code table} holds its monitor,
   * and fail if it has not finished within the bound.
   */
  private static <T> T underTableMonitor(final RegionTable table, final String what, final Callable<T> operation)
      throws Exception {
    final CountDownLatch holding = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final ExecutorService threads = Executors.newFixedThreadPool(2);
    try {
      threads.submit(() -> {
        synchronized (table) {
          holding.countDown();
          release.await(BOUND_SECONDS * 3L, TimeUnit.SECONDS);
        }
        return null;
      });
      assertTrue(holding.await(BOUND_SECONDS, TimeUnit.SECONDS), "the holder must take the table's monitor");
      final Future<T> result = threads.submit(operation);
      try {
        return result.get(BOUND_SECONDS, TimeUnit.SECONDS);
      } catch (final TimeoutException neverFinished) {
        result.cancel(true);
        throw new AssertionError("MEM-202: " + what + " waited for the region table's monitor", neverFinished);
      }
    } finally {
      release.countDown();
      threads.shutdownNow();
    }
  }

  @Test
  @DisplayName("MEM-202: byte relief finishes while another owner holds the table's monitor")
  void byteReliefFinishesUnderTheTablesMonitor() throws Exception {
    final KeyValueLeafPage page = lazilyLoadedRecordPage();
    try {
      final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      cache.put(keyFor(1), page);
      final RegionTable table = page.getRegionTable();
      assertNotNull(table, "the fixture must cache a record page that has a region table");
      assertTrue(table.tryRetain(), "a reader must be able to pin the table it reads through");
      try {
        final long before = cache.getCurrentFrameBytes();
        final long reported = underTableMonitor(table, "byte relief", () -> cache.evictBytesUnderPressure(1L));
        assertTrue(reported > 0L, "relief must have freed frames, or the comparison below is vacuous");
        assertEquals(before - cache.getCurrentFrameBytes(), reported,
            "what relief reports is the drop of the cache's frame bytes");
      } finally {
        table.close();
      }
    } finally {
      page.close();
    }
  }

  @Test
  @DisplayName("MEM-202: slot relief finishes for every size class while the table's monitor is held")
  void slotReliefFinishesUnderTheTablesMonitor() throws Exception {
    final KeyValueLeafPage page = lazilyLoadedRecordPage();
    try {
      final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
      cache.put(keyFor(1), page);
      final RegionTable table = page.getRegionTable();
      assertNotNull(table, "the fixture must cache a record page that has a region table");
      assertTrue(table.tryRetain(), "a reader must be able to pin the table it reads through");
      try {
        // Every class, so the one the page's own frame answers cannot hide the table's probe.
        for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
          final int probed = classIdx;
          underTableMonitor(table, "slot relief of class " + probed, () -> cache.evictOneFrameOfClass(probed));
        }
      } finally {
        table.close();
      }
    } finally {
      page.close();
    }
  }

  @Test
  @DisplayName("MEM-202: putIfAbsent finishes while the table's monitor is held")
  void putIfAbsentFinishesUnderTheTablesMonitor() throws Exception {
    final KeyValueLeafPage page = lazilyLoadedRecordPage();
    try {
      final RegionTable table = page.getRegionTable();
      assertNotNull(table, "the fixture must produce a record page that has a region table");
      assertTrue(table.tryRetain(), "a reader must be able to pin the table it reads through");
      try {
        final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
        final PageReference key = keyFor(1);
        underTableMonitor(table, "putIfAbsent", () -> {
          cache.putIfAbsent(key, page);
          return null;
        });
        assertEquals(page, cache.get(key), "the page is admitted");
        assertTrue(cache.getCurrentFrameBytes() > 0L, "and charged for the frames it holds");
      } finally {
        table.close();
      }
    } finally {
      page.close();
    }
  }

  @Test
  @DisplayName("MEM-202: a guarded load finishes while the table's monitor is held")
  void guardedLoadFinishesUnderTheTablesMonitor() throws Exception {
    final KeyValueLeafPage page = lazilyLoadedRecordPage();
    try {
      final RegionTable table = page.getRegionTable();
      assertNotNull(table, "the fixture must produce a record page that has a region table");
      assertTrue(table.tryRetain(), "a reader must be able to pin the table it reads through");
      try {
        final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
        final PageReference key = keyFor(1);
        final KeyValueLeafPage guarded =
            underTableMonitor(table, "getOrLoadAndGuard", () -> cache.getOrLoadAndGuard(key, _ -> page));
        assertEquals(page, guarded, "the loaded page is handed to the caller");
        guarded.releaseGuard();
        assertTrue(cache.getCurrentFrameBytes() > 0L, "and charged for the frames it holds");
      } finally {
        table.close();
      }
    } finally {
      page.close();
    }
  }
}
