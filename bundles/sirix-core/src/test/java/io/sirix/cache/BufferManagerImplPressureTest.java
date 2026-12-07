/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.slf4j.LoggerFactory;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-103 and MEM-402 for the pressure listener the buffer manager registers. A slot shortfall of
 * class <em>c</em> evicts one unguarded frame of <em>c</em>, in tier order (combined record pages,
 * HOT leaves, record fragments, native HOT fragments), and nothing else: frames of other classes
 * and the heap caches stay. A byte shortfall sheds every cache as before. Each relief is logged
 * with the shortfall kind, its amount, the requesting class and the bytes each frame tier freed.
 *
 * <p>
 * The same registering constructor installs the compact-image relief of MEM-301, so the lifetime of
 * that registration is pinned here too: a manager answers for the pool until it closes, and never
 * after.
 */
@ResourceLock("FrameSlotAllocator.pressureListener")
final class BufferManagerImplPressureTest {

  private static final long SIXTY_FOUR_KIB = 64L * 1024L;
  private static final long FOUR_KIB = 4096L;
  private static final int SIXTY_FOUR = 4;

  private final HeapCacheBudget heap = new HeapCacheBudget(Runtime.getRuntime().maxMemory(), ignored -> null);
  private FrameSlotAllocator.PressureListener previousListener;
  private CompactImagePool.Relief previousRelief;
  private BufferManagerImpl manager;
  private ShardedPageCache<CacheablePage> recordPages;
  private ShardedPageCache<CacheablePage> hotLeaves;
  private ShardedPageCache<CacheablePage> fragments;
  private ShardedPageCache<CacheablePage> hotFragments;

  @BeforeEach
  void setUp() {
    previousListener = FrameSlotAllocator.pressureListener();
    previousRelief = CompactImagePool.engineRelief();
    manager = new BufferManagerImpl(1L << 20, 64L << 20, 16L << 20, 4, 4, 4, heap);
    recordPages = MemCacheSeam.recordPages(manager);
    hotLeaves = MemCacheSeam.hotLeaves(manager);
    fragments = MemCacheSeam.recordFragments(manager);
    hotFragments = MemCacheSeam.nativeHotFragments(manager);
  }

  @AfterEach
  void tearDown() {
    try {
      manager.close();
    } finally {
      FrameSlotAllocator.setPressureListener(previousListener);
      CompactImagePool.setEngineRelief(previousRelief);
    }
  }

  private static void fire(final int requestingClass, final FrameSlotAllocator.ShortfallKind kind, final long amount) {
    FrameSlotAllocator.pressureListener().onPressure(kind, amount, requestingClass);
  }

  private PageReference cachedHeapPage() {
    final PageReference key = new PageReference().setKey(987654L).revisionCacheKey(1);
    final NamePage page = new NamePage();
    manager.getPageCache().put(key, page);
    assertNotNull(manager.getPageCache().get(key));
    return key;
  }

  @Test
  @DisplayName("MEM-301: a manager is the compact-image relief until it closes, and a newer one's relief stays")
  void aClosedManagerStopsBeingTheCompactImageRelief() {
    final CompactImagePool.Relief fixtureRelief = CompactImagePool.engineRelief();
    assertNotNull(fixtureRelief, "a registering manager installs its compact half as the pool's relief");

    final BufferManagerImpl second = new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 4, 4, 4, heap);
    try {
      final CompactImagePool.Relief secondRelief = CompactImagePool.engineRelief();
      assertNotNull(secondRelief);
      assertNotSame(fixtureRelief, secondRelief, "the newer manager's compact half takes over as the relief");

      manager.close();
      assertSame(secondRelief, CompactImagePool.engineRelief(),
          "closing an older manager must not withdraw the newer manager's relief");
    } finally {
      second.close();
    }
    assertNull(CompactImagePool.engineRelief(), "the manager that was the relief withdrew it when it closed");
  }

  @Test
  @DisplayName("MEM-301: a manager whose compact retention is off never becomes the pool's relief")
  void aManagerWithoutACompactHalfRegistersNoRelief() {
    final CompactImagePool.Relief fixtureRelief = CompactImagePool.engineRelief();
    assertNotNull(fixtureRelief, "a registering manager with a spendable share installs its relief");

    // A share below the pool's slab unit funds no block, so this manager's compact half owns none.
    final HeapCacheBudget subUnitShare = new HeapCacheBudget(Runtime.getRuntime().maxMemory(),
        name -> BufferManagerImpl.HOT_HEAP_CACHE_BYTES_PROPERTY.equals(name)
            ? "131072"
            : null);
    try (BufferManagerImpl withoutCompactHalf =
        new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 4, 4, 4, subUnitShare)) {
      assertEquals(0L, withoutCompactHalf.getHeapHOTLeafFragmentCacheMaxWeightBytes(),
          "the share funds no block, so the compact half is disabled");
      assertSame(fixtureRelief, CompactImagePool.engineRelief(),
          "a half that can hold no compact image must not take over as the pool's relief");
    }
    assertSame(fixtureRelief, CompactImagePool.engineRelief(),
        "and closing it must leave the relief of the manager that owns one");
  }

  @Test
  @DisplayName("MEM-103: a slot shortfall evicts one record-page frame of its class and nothing else")
  void aSlotShortfallEvictsOneFrameOfItsClassFromTheFirstTier() {
    final FramePageStub record = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(recordPages);
    final FramePageStub otherClass = FramePageStub.ofFrame(2, FOUR_KIB).cachedIn(recordPages);
    final FramePageStub hotLeaf = FramePageStub.ofFrame(3, SIXTY_FOUR_KIB).cachedIn(hotLeaves);
    final PageReference heapPage = cachedHeapPage();

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.SLOTS, 1L);

    assertTrue(record.isClosed(), "the first tier holding a frame of the class gives it up");
    assertFalse(hotLeaf.isClosed(), "one slot is enough: later tiers keep theirs");
    assertFalse(otherClass.isClosed(), "frames of other classes stay");
    assertNotNull(manager.getPageCache().get(heapPage), "slot relief does not shed the heap caches");
  }

  @Test
  @DisplayName("MEM-103: without a record-page frame of the class, slot relief falls through the tiers in order")
  void slotReliefFallsThroughTheTiersInOrder() {
    final FramePageStub hotLeaf = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(hotLeaves);
    final FramePageStub fragment = FramePageStub.ofFrame(2, SIXTY_FOUR_KIB).cachedIn(fragments);
    final FramePageStub hotFragment = FramePageStub.ofFrame(3, SIXTY_FOUR_KIB).cachedIn(hotFragments);
    FramePageStub.ofFrame(4, FOUR_KIB).cachedIn(recordPages);

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.SLOTS, 1L);
    assertTrue(hotLeaf.isClosed(), "HOT leaves come second");
    assertFalse(fragment.isClosed());

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.SLOTS, 1L);
    assertTrue(fragment.isClosed(), "record fragments come third");
    assertFalse(hotFragment.isClosed());

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.SLOTS, 1L);
    assertTrue(hotFragment.isClosed(), "native HOT fragments come last");
  }

  @Test
  @DisplayName("MEM-103: slot relief for the 4 KiB class evicts a 4 KiB frame only")
  void slotReliefForTheSmallestClass() {
    final FramePageStub small = FramePageStub.ofFrame(1, FOUR_KIB).cachedIn(recordPages);
    final FramePageStub large = FramePageStub.ofFrame(2, SIXTY_FOUR_KIB).cachedIn(recordPages);

    fire(0, FrameSlotAllocator.ShortfallKind.SLOTS, 1L);

    assertTrue(small.isClosed());
    assertFalse(large.isClosed());
  }

  @Test
  @DisplayName("MEM-103: a byte shortfall sheds the frame caches and the heap caches, whatever the class")
  void aByteShortfallShedsEveryCache() {
    final FramePageStub record = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(recordPages);
    final PageReference heapPage = cachedHeapPage();

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, SIXTY_FOUR_KIB);

    assertTrue(record.isClosed());
    assertNull(manager.getPageCache().get(heapPage));
  }

  @Test
  @DisplayName("MEM-402: the pressure log names the shortfall kind, amount, requesting class and bytes freed per tier")
  void theReliefIsLogged() {
    // Four 64 KiB frames in every tier: what a relief frees differs from what each tier still holds.
    long key = 1;
    for (final ShardedPageCache<CacheablePage> tier : List.of(recordPages, fragments, hotLeaves, hotFragments)) {
      for (int i = 0; i < 4; i++) {
        FramePageStub.ofFrame(key++, SIXTY_FOUR_KIB).cachedIn(tier);
      }
    }
    final Logger logger = (Logger) LoggerFactory.getLogger(BufferManagerImpl.class);
    final Level previous = logger.getLevel();
    final ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    logger.addAppender(log);
    logger.setLevel(Level.DEBUG);
    try {
      fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.SLOTS, 1L);
      fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, 3L * SIXTY_FOUR_KIB);
    } finally {
      logger.setLevel(previous);
      logger.detachAppender(log);
      log.stop();
    }
    final List<String> relieved = log.list.stream()
                                          .map(ILoggingEvent::getFormattedMessage)
                                          .filter(message -> message.startsWith("Allocator pressure relieved"))
                                          .toList();
    assertEquals(2, relieved.size(), String.valueOf(relieved));
    assertEquals("Allocator pressure relieved: SLOTS shortfall of 1 for frame class 4; freed recordPage 65536 B, "
        + "fragment 0 B, hotLeaf 0 B, hotFragment 0 B", relieved.get(0));
    assertEquals(
        "Allocator pressure relieved: BYTES shortfall of 196608 for frame class 4; freed recordPage 65536 B, "
            + "fragment 65536 B, hotLeaf 65536 B, hotFragment 65536 B",
        relieved.get(1), "every tier sheds a quarter of what it holds");
  }
}
