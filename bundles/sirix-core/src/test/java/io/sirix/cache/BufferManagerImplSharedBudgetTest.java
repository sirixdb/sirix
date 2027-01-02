/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import java.lang.foreign.Arena;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Set;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-201 for the buffer manager whose frame caches share the allocator's frame budget: no frame
 * cache has a cap, the removed cap properties are refused, and the limits that remain are the ones
 * the requirement names. The heap-only caches hold no frame and keep the bounds they had while the
 * record-page cache took a fixed share; the test seam caps a cache exactly as an explicit weight
 * does; the verification manager keeps its fixed caps.
 */
@ResourceLock("FrameSlotAllocator.pressureListener")
@ExtendWith(PoolReliefRestored.class)
final class BufferManagerImplSharedBudgetTest {

  private static final long PAGE_CACHE_BYTES = 1L << 20;

  /**
   * The sweeper thread of each frame-holding cache, in the order {@code startClockSweepers} starts
   * them.
   */
  private static final List<String> FRAME_CACHE_SWEEPERS = List.of("ClockSweeper-RecordPage-GLOBAL",
      "ClockSweeper-FragmentPage-GLOBAL", "ClockSweeper-HOTLeafPage-GLOBAL", "ClockSweeper-HOTLeafFragment-GLOBAL");

  private final HeapCacheBudget heap = new HeapCacheBudget(Runtime.getRuntime().maxMemory(), ignored -> null);
  private FrameSlotAllocator.PressureListener previousListener;

  @BeforeEach
  void setUp() {
    previousListener = FrameSlotAllocator.pressureListener();
  }

  @AfterEach
  void tearDown() {
    FrameSlotAllocator.setPressureListener(previousListener);
  }

  /** The manager of an allocator budget of which {@code recordPageShare} is half. */
  private BufferManagerImpl shared(final long recordPageShare, final Map<String, String> properties) {
    return new BufferManagerImpl(PAGE_CACHE_BYTES, 2 * recordPageShare, 4, properties::get, heap);
  }

  private BufferManagerImpl explicit(final long recordPageBytes, final long fragmentBytes) {
    return new BufferManagerImpl(PAGE_CACHE_BYTES, recordPageBytes, fragmentBytes, 4, 4, 4, heap);
  }

  /** The test seam for an allocator budget of which {@code recordPageShare} is half. */
  private BufferManagerImpl seam(final long recordPageShare, final long recordPageCap, final long fragmentCap) {
    return BufferManagerImpl.withTestCaps(PAGE_CACHE_BYTES, 2 * recordPageShare, 4, recordPageCap, fragmentCap, heap);
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, 64L << 10, 8L << 20, (64L << 20) + 7, 1L << 30, 256L << 30})
  @DisplayName("MEM-201: the frame caches have no cap, and the heap-only caches keep their bounds")
  void theHeapOnlyCachesKeepTheirBounds(final long recordPageShare) {
    try (BufferManagerImpl before = explicit(recordPageShare, 1L << 20)) {
      final long miniPages = before.getHOTMiniPageCacheMaxWeightBytes();
      final long blobs = before.getProjectionBlobCache().getMaxWeightBytes();
      final long compactImages = before.getHeapHOTLeafFragmentCacheMaxWeightBytes();
      try (BufferManagerImpl manager = shared(recordPageShare, Map.of())) {
        assertEquals(0L, manager.getRecordPageCacheMaxWeightBytes());
        assertEquals(0L, manager.getRecordPageFragmentCacheMaxWeightBytes());
        assertEquals(0L, manager.getHOTLeafPageCacheMaxWeightBytes());
        assertEquals(0L, manager.getNativeHOTLeafFragmentCacheMaxWeightBytes());
        assertEquals(miniPages, manager.getHOTMiniPageCacheMaxWeightBytes(), "resolved slots are heap-only");
        assertEquals(blobs, manager.getProjectionBlobCache().getMaxWeightBytes(), "verified blobs are heap-only");
        assertEquals(compactImages, manager.getHeapHOTLeafFragmentCacheMaxWeightBytes(),
            "compact images are heap-only");
      }
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {64L << 20, 128L << 20, 1L << 30, 16L << 30})
  @DisplayName("MEM-201: a manager for a frame budget keeps the heap-only bounds of that budget's allocator")
  void aManagerForAFrameBudgetKeepsTheHeapOnlyBounds(final long allocatorBudget) {
    // At the default reserves the frame budget is the allocator budget less an eighth and a sixteenth.
    final long frameBudget = allocatorBudget - allocatorBudget / 8 - allocatorBudget / 16;
    try (BufferManagerImpl before = explicit(allocatorBudget / 2, 1L << 20);
        BufferManagerImpl manager = new BufferManagerImpl(frameBudget, ignored -> null, heap)) {
      assertEquals(0L, manager.getRecordPageCacheMaxWeightBytes());
      assertEquals(before.getHOTMiniPageCacheMaxWeightBytes(), manager.getHOTMiniPageCacheMaxWeightBytes());
      assertEquals(before.getProjectionBlobCache().getMaxWeightBytes(),
          manager.getProjectionBlobCache().getMaxWeightBytes());
      assertEquals(before.getHeapHOTLeafFragmentCacheMaxWeightBytes(),
          manager.getHeapHOTLeafFragmentCacheMaxWeightBytes());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {64L << 10, 8L << 20, (64L << 20) + 7, 1L << 30, 256L << 30})
  @DisplayName("MEM-201: the test seam's record-page weight sizes every HOT cache as an explicit weight does")
  void theTestSeamSizesTheHotCachesAsAnExplicitWeightDoes(final long cap) {
    try (BufferManagerImpl explicit = explicit(cap, 1L << 20)) {
      final long hotLeaves = explicit.getHOTLeafPageCacheMaxWeightBytes();
      final long hotFragments = explicit.getNativeHOTLeafFragmentCacheMaxWeightBytes();
      final long miniPages = explicit.getHOTMiniPageCacheMaxWeightBytes();
      final long blobs = explicit.getProjectionBlobCache().getMaxWeightBytes();
      // The sizing share is not the cap: a record-page weight replaces it.
      try (BufferManagerImpl manager = seam(3L << 20, cap, 0L)) {
        assertEquals(cap, manager.getRecordPageCacheMaxWeightBytes());
        assertEquals(0L, manager.getRecordPageFragmentCacheMaxWeightBytes(), "the other weight is not set");
        assertEquals(hotLeaves, manager.getHOTLeafPageCacheMaxWeightBytes());
        assertEquals(hotFragments, manager.getNativeHOTLeafFragmentCacheMaxWeightBytes());
        assertEquals(miniPages, manager.getHOTMiniPageCacheMaxWeightBytes());
        assertEquals(blobs, manager.getProjectionBlobCache().getMaxWeightBytes());
      }
    }
  }

  @Test
  @DisplayName("MEM-201: the test seam's fragment weight caps the record fragments and nothing else")
  void theTestSeamFragmentWeightCapsOnlyTheRecordFragments() {
    try (BufferManagerImpl uncapped = shared(32L << 20, Map.of());
        BufferManagerImpl manager = seam(32L << 20, 0L, 5L << 20)) {
      assertEquals(5L << 20, manager.getRecordPageFragmentCacheMaxWeightBytes());
      assertEquals(0L, manager.getRecordPageCacheMaxWeightBytes());
      assertEquals(0L, manager.getHOTLeafPageCacheMaxWeightBytes());
      assertEquals(0L, manager.getNativeHOTLeafFragmentCacheMaxWeightBytes());
      assertEquals(uncapped.getHOTMiniPageCacheMaxWeightBytes(), manager.getHOTMiniPageCacheMaxWeightBytes());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, -1L, Long.MIN_VALUE})
  @DisplayName("MEM-201: a test seam without a positive weight is the manager of a database")
  void aTestSeamWithoutWeightsIsTheManagerOfADatabase(final long noWeight) {
    try (BufferManagerImpl database = shared(32L << 20, Map.of());
        BufferManagerImpl manager = seam(32L << 20, noWeight, noWeight)) {
      assertEquals(0L, manager.getRecordPageCacheMaxWeightBytes());
      assertEquals(0L, manager.getRecordPageFragmentCacheMaxWeightBytes());
      assertEquals(0L, manager.getHOTLeafPageCacheMaxWeightBytes());
      assertEquals(0L, manager.getNativeHOTLeafFragmentCacheMaxWeightBytes());
      assertEquals(database.getHOTMiniPageCacheMaxWeightBytes(), manager.getHOTMiniPageCacheMaxWeightBytes());
      assertEquals(database.getProjectionBlobCache().getMaxWeightBytes(),
          manager.getProjectionBlobCache().getMaxWeightBytes());
    }
  }

  @ParameterizedTest
  @CsvSource({"sirix.cache.recordPage,8388608", "sirix.cache.recordPage,512M", "sirix.cache.recordPage,0",
      "sirix.cache.recordPage,''", "sirix.cache.recordPageFragment,4194304", "sirix.cache.recordPageFragment,-4M",
      "sirix.cache.recordPageFragment,many"})
  @DisplayName("MEM-201: a removed cap that is set fails configuration before a pressure listener is registered")
  void aRemovedCapFailsConfiguration(final String property, final String value) {
    final IllegalArgumentException failure =
        assertThrows(IllegalArgumentException.class, () -> shared(32L << 20, Map.of(property, value)).close());

    assertTrue(failure.getMessage().contains(property), failure.getMessage());
    assertSame(previousListener, FrameSlotAllocator.pressureListener(),
        "a manager that was never built registers no pressure listener");
  }

  @Test
  @DisplayName("MEM-201: a clock sweeper reclaims below a cap, so only a capped cache gets one")
  void onlyACappedCacheGetsAClockSweeper() {
    final RevisionEpochTracker epochs = new RevisionEpochTracker(RevisionEpochTracker.defaultSlotCount());
    try (BufferManagerImpl database = shared(32L << 20, Map.of())) {
      database.startClockSweepers(epochs);
      final List<String> sweepers = database.clockSweeperThreadNames();
      // MEM-201's capped-cache sweepers must actually run and must not keep the JVM alive.
      final Set<Thread> running = Thread.getAllStackTraces().keySet();
      for (final String name : sweepers) {
        final List<Thread> matching = running.stream().filter(thread -> thread.getName().equals(name)).toList();
        assertTrue(!matching.isEmpty(), "a registered sweeper must be running");
        for (final Thread thread : matching) {
          assertTrue(thread.isDaemon(), "sweepers must not prevent process shutdown");
        }
      }

      assertEquals(List.of(), sweepersOfTheFrameCaches(sweepers),
          "a frame cache of a database's manager has no cap, so relief on a refused request is its only reclamation");
      assertTrue(database.getHeapHOTLeafFragmentCacheMaxWeightBytes() > 0, "the compact half keeps its heap cap");
      assertTrue(sweepers.contains("ClockSweeper-HOTLeafFragmentHeap-GLOBAL"), sweepers.toString());
      assertTrue(database.getHOTMiniPageCacheMaxWeightBytes() > 0, "the mini pages keep their heap cap");
      assertTrue(sweepers.contains("ClockSweeper-HOTMiniPage-GLOBAL"), sweepers.toString());
    }
    try (Arena arena = Arena.ofShared(); BufferManagerImpl seam = seam(32L << 20, 2 * 65536L, 16L << 20)) {
      seam.startClockSweepers(epochs);

      assertEquals(FRAME_CACHE_SWEEPERS, sweepersOfTheFrameCaches(seam.clockSweeperThreadNames()),
          "a frame cache that the test seam caps keeps the sweeper that defends that cap");

      // Names can be shared by another manager. Prove this manager's worker actually reclaims
      // this cache, without a foreground put that could perform the eviction itself.
      final Cache<PageReference, KeyValueLeafPage> cache = seam.getRecordPageCache();
      final KeyValueLeafPage[] pages = new KeyValueLeafPage[3];
      final ResourceConfiguration config = new ResourceConfiguration.Builder("sweeper-runtime").build();
      for (int i = 0; i < pages.length; i++) {
        pages[i] = new KeyValueLeafPage(i, IndexType.DOCUMENT, config, 1, arena.allocate(65536), null);
        assertTrue(pages[i].acquireGuard());
        cache.put(new PageReference().setKey(i).setDatabaseId(0).setResourceId(0), pages[i]);
      }
      assertEquals(3L, cache.asMap().size(), "pinned pages remain owned even above the cap");
      for (final KeyValueLeafPage page : pages) {
        page.releaseGuard();
      }
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (cache.asMap().size() == pages.length && System.nanoTime() - deadline < 0) {
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
      }
      assertTrue(cache.asMap().size() < pages.length,
          "the owning manager's sweeper must reclaim after pins are released");
    }
  }

  private static List<String> sweepersOfTheFrameCaches(final List<String> started) {
    return FRAME_CACHE_SWEEPERS.stream().filter(started::contains).toList();
  }

  @Test
  @DisplayName("MEM-201: the verification manager keeps a cap on each frame cache and is no pressure listener")
  void theVerificationManagerKeepsItsCaps() {
    try (BufferManagerImpl verification = BufferManagerImpl.forVerification()) {
      assertEquals(1L << 20, verification.getRecordPageCacheMaxWeightBytes());
      assertEquals(1L << 20, verification.getRecordPageFragmentCacheMaxWeightBytes());
      assertTrue(verification.getHOTLeafPageCacheMaxWeightBytes() > 0, "the pool cannot ask it for HOT leaves");
      assertTrue(verification.getNativeHOTLeafFragmentCacheMaxWeightBytes() > 0,
          "the pool cannot ask it for HOT fragments");
      assertSame(previousListener, FrameSlotAllocator.pressureListener(),
          "the verification manager must not replace the database's pressure listener");
    }
  }
}
