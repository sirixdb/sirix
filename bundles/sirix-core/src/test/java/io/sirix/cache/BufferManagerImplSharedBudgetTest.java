/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.Databases;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-201 for the buffer manager whose frame caches share the allocator's frame budget: what the
 * optional caps do to every cache, and what stays as it was. The heap-only caches hold no frame and
 * keep the bounds they had while the record-page cache took a fixed share; a record-page cap sizes
 * the HOT caches exactly as an explicit record-page weight does.
 */
@ResourceLock("FrameSlotAllocator.pressureListener")
final class BufferManagerImplSharedBudgetTest {

  private static final long PAGE_CACHE_BYTES = 1L << 20;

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

  @ParameterizedTest
  @ValueSource(longs = {0L, 64L << 10, 8L << 20, (64L << 20) + 7, 1L << 30, 256L << 30})
  @DisplayName("MEM-201: without caps the frame caches have none, and the heap-only caches keep their bounds")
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
  @DisplayName("MEM-201: a record-page cap sizes every HOT cache as an explicit record-page weight does")
  void aRecordPageCapSizesTheHotCachesAsToday(final long cap) {
    try (BufferManagerImpl today = explicit(cap, 1L << 20)) {
      final long hotLeaves = today.getHOTLeafPageCacheMaxWeightBytes();
      final long hotFragments = today.getNativeHOTLeafFragmentCacheMaxWeightBytes();
      final long miniPages = today.getHOTMiniPageCacheMaxWeightBytes();
      final long blobs = today.getProjectionBlobCache().getMaxWeightBytes();
      // The sizing share is not the cap: a cap that is set replaces it.
      try (BufferManagerImpl manager = shared(3L << 20, Map.of(Databases.PROP_RECORD_PAGE_CACHE, Long.toString(cap)))) {
        assertEquals(cap, manager.getRecordPageCacheMaxWeightBytes());
        assertEquals(0L, manager.getRecordPageFragmentCacheMaxWeightBytes(), "the other cap is not set");
        assertEquals(hotLeaves, manager.getHOTLeafPageCacheMaxWeightBytes());
        assertEquals(hotFragments, manager.getNativeHOTLeafFragmentCacheMaxWeightBytes());
        assertEquals(miniPages, manager.getHOTMiniPageCacheMaxWeightBytes());
        assertEquals(blobs, manager.getProjectionBlobCache().getMaxWeightBytes());
      }
    }
  }

  @Test
  @DisplayName("MEM-201: a fragment cap caps the record fragments and nothing else")
  void aFragmentCapCapsOnlyTheRecordFragments() {
    try (BufferManagerImpl uncapped = shared(32L << 20, Map.of());
        BufferManagerImpl manager = shared(32L << 20, Map.of(Databases.PROP_RECORD_PAGE_FRAGMENT_CACHE, "5M"))) {
      assertEquals(5L << 20, manager.getRecordPageFragmentCacheMaxWeightBytes(), "a cap takes a byte unit");
      assertEquals(0L, manager.getRecordPageCacheMaxWeightBytes());
      assertEquals(0L, manager.getHOTLeafPageCacheMaxWeightBytes());
      assertEquals(0L, manager.getNativeHOTLeafFragmentCacheMaxWeightBytes());
      assertEquals(uncapped.getHOTMiniPageCacheMaxWeightBytes(), manager.getHOTMiniPageCacheMaxWeightBytes());
    }
  }

  @ParameterizedTest
  @CsvSource({"sirix.cache.recordPage,0", "sirix.cache.recordPage,-1", "sirix.cache.recordPage,many",
      "sirix.cache.recordPage,''", "sirix.cache.recordPageFragment,0", "sirix.cache.recordPageFragment,-4M",
      "sirix.cache.recordPageFragment,9999999999G"})
  @DisplayName("MEM-201: a cap that is set but is not a positive byte count fails configuration")
  void aMalformedCapFailsConfiguration(final String property, final String value) {
    final IllegalArgumentException failure =
        assertThrows(IllegalArgumentException.class, () -> shared(32L << 20, Map.of(property, value)).close());

    assertTrue(failure.getMessage().contains(property), failure.getMessage());
    assertSame(previousListener, FrameSlotAllocator.pressureListener(),
        "a manager that was never built registers no pressure listener");
  }

  @Test
  @DisplayName("MEM-201: the manager asks for its two caps by their documented names")
  void theCapsAreReadByTheirDocumentedNames() {
    assertEquals("sirix.cache.recordPage", Databases.PROP_RECORD_PAGE_CACHE);
    assertEquals("sirix.cache.recordPageFragment", Databases.PROP_RECORD_PAGE_FRAGMENT_CACHE);
    try (BufferManagerImpl manager =
        shared(32L << 20, Map.of("sirix.cache.recordPage", "6291456", "sirix.cache.recordPageFragment", "2097152"))) {
      assertEquals(6L << 20, manager.getRecordPageCacheMaxWeightBytes());
      assertEquals(2L << 20, manager.getRecordPageFragmentCacheMaxWeightBytes());
    }
  }
}
