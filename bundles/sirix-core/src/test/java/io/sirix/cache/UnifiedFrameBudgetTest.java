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
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-201 — one frame budget, no per-cache caps. The frame-holding caches (record pages, record
 * fragments, HOT leaves, the native half of the HOT fragment cache) have no weight cap, default or
 * configured: their joint frame use is bounded only by <em>L_f</em>, and each of them alone can
 * hold frames up to <em>L_f</em>. {@code sirix.cache.recordPage} and
 * {@code sirix.cache.recordPageFragment}, the caps of earlier versions, fail initialization as
 * removed when set.
 *
 * <p>
 * Driven through the {@code HeapCacheBudget} property seam and the explicit-policy constructor seam
 * of {@link MemCacheSeam}; the caches are filled with weight-only pages, so the test measures
 * capacity, not the allocator.
 */
@MemPlanned(step = 2, value = {"MEM-201"})
@ResourceLock("FrameSlotAllocator.pressureListener")
final class UnifiedFrameBudgetTest {

  private static final long KIB = 1024L;
  private static final long MIB = 1024L * KIB;
  private static final long PAGE = 64 * KIB;
  private static final long BUDGET = 32 * MIB;

  /** The frame-holding caches of MEM-201. */
  enum Tier {
    RECORD_PAGES, RECORD_FRAGMENTS, HOT_LEAVES, NATIVE_HOT_FRAGMENTS;

    ShardedPageCache<CacheablePage> of(final BufferManagerImpl manager) {
      return switch (this) {
        case RECORD_PAGES -> MemCacheSeam.recordPages(manager);
        case RECORD_FRAGMENTS -> MemCacheSeam.recordFragments(manager);
        case HOT_LEAVES -> MemCacheSeam.hotLeaves(manager);
        case NATIVE_HOT_FRAGMENTS -> MemCacheSeam.nativeHotFragments(manager);
      };
    }
  }

  private final HeapCacheBudget heap = new HeapCacheBudget(Runtime.getRuntime().maxMemory(), ignored -> null);
  private FrameSlotAllocator.PressureListener previousListener;
  private FrameSlotAllocator allocator;
  private BufferManagerImpl manager;
  private long frameLimit;

  @BeforeEach
  void setUp() {
    previousListener = FrameSlotAllocator.pressureListener();
    allocator = new FrameSlotAllocator(BUDGET);
    frameLimit = FrameBudgetOracle.frameCommitLimit(allocator);
  }

  @AfterEach
  void tearDown() {
    try {
      if (manager != null) {
        manager.close();
      }
    } finally {
      FrameSlotAllocator.setPressureListener(previousListener);
      allocator.shutdown();
    }
  }

  private void openManager(final Map<String, String> properties) {
    manager = MemCacheSeam.newBufferManager(frameLimit, properties, heap);
  }

  private List<MemCachePageStub> fill(final ShardedPageCache<CacheablePage> cache, final long frameBytes) {
    final List<MemCachePageStub> pages = new ArrayList<>();
    for (long index = 0; index * PAGE < frameBytes; index++) {
      pages.add(MemCacheSeam.putWeighing(cache, index, PAGE));
    }
    return pages;
  }

  @ParameterizedTest
  @EnumSource(Tier.class)
  @DisplayName("MEM-201: each frame cache alone holds frames up to L_f")
  void eachFrameCacheAloneHoldsFramesUpToTheFrameCommitLimit(final Tier tier) {
    openManager(Map.of());
    final ShardedPageCache<CacheablePage> cache = tier.of(manager);

    final List<MemCachePageStub> pages = fill(cache, frameLimit);

    assertEquals(frameLimit, cache.getCurrentWeightBytes(), "MEM-201: " + tier + " must hold the whole frame budget");
    assertEquals(frameLimit / PAGE, cache.size(), "MEM-201: no " + tier + " entry may be shed below L_f");
    assertFalse(pages.stream().anyMatch(MemCachePageStub::isTornDown), "MEM-201: nothing evicted by a cap");
    assertTrue(MemCacheSeam.isUncapped(cache.getMaxWeightBytes(), frameLimit),
        "MEM-201: " + tier + " must carry no cap below L_f, max weight " + cache.getMaxWeightBytes());
  }

  @ParameterizedTest
  @EnumSource(Tier.class)
  @DisplayName("MEM-201: a frame cache holds the whole budget again after another cache has held it")
  void aFrameCacheHoldsTheWholeBudgetAfterAnotherHasHeldIt(final Tier tier) {
    openManager(Map.of());
    final Tier other = Tier.values()[(tier.ordinal() + 1) % Tier.values().length];
    final ShardedPageCache<CacheablePage> first = other.of(manager);
    fill(first, frameLimit);
    first.clear();

    final ShardedPageCache<CacheablePage> cache = tier.of(manager);
    fill(cache, frameLimit);

    assertEquals(frameLimit, cache.getCurrentWeightBytes(),
        "MEM-201: " + tier + " must hold the whole frame budget once " + other + " has given it up");
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "8388608", "512M", "0", "-1", "many", ""})
  @DisplayName("MEM-201: sirix.cache.recordPage is removed and fails initialization when set")
  void theRecordPageCapIsRefusedAsRemoved(final String value) {
    assertRefusedAsRemoved(Databases.PROP_RECORD_PAGE_CACHE, value);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "4194304", "5M", "0", "-4M", "many", ""})
  @DisplayName("MEM-201: sirix.cache.recordPageFragment is removed and fails initialization when set")
  void theFragmentCapIsRefusedAsRemoved(final String value) {
    assertRefusedAsRemoved(Databases.PROP_RECORD_PAGE_FRAGMENT_CACHE, value);
  }

  private void assertRefusedAsRemoved(final String property, final String value) {
    final IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
        () -> openManager(Map.of(property, value)), "MEM-201: " + property + "=" + value + " must fail initialization");

    assertTrue(refusal.getMessage().contains(property), "MEM-201: the refusal names the property: " + refusal);
    assertTrue(refusal.getMessage().contains("removed"), "MEM-201: the refusal says it is removed: " + refusal);
    assertTrue(refusal.getMessage().contains("sirix.allocator.maxSize"),
        "MEM-201: the refusal names the one budget setting: " + refusal);
  }

  @Test
  @DisplayName("MEM-201: the names of the removed caps stay what they were")
  void theRemovedCapsKeepTheirNames() {
    assertEquals("sirix.cache.recordPage", Databases.PROP_RECORD_PAGE_CACHE);
    assertEquals("sirix.cache.recordPageFragment", Databases.PROP_RECORD_PAGE_FRAGMENT_CACHE);
  }

  @Test
  @MemPlanned(step = 1, value = {"MEM-201", "MEM-109"})
  @DisplayName("MEM-201: every size class has address space for the whole frame budget (MEM-109)")
  void everySizeClassHasAddressSpaceForTheWholeFrameBudget() {
    final FrameSlotAllocator large = new FrameSlotAllocator(64L * 1024 * MIB);
    try {
      final long limit = FrameBudgetOracle.frameCommitLimit(large);
      for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
        final long capacity = (long) large.slotCount(classIdx) * FrameSlotAllocator.SIZE_CLASSES[classIdx];
        assertTrue(capacity >= limit,
            "MEM-201: class " + classIdx + " holds " + capacity + " bytes of slots, less than L_f " + limit);
      }
    } finally {
      large.shutdown();
    }
  }
}
