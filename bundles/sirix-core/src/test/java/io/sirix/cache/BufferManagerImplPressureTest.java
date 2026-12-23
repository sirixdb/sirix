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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-103, MEM-202 and MEM-402 for the pressure listener the buffer manager registers. A slot
 * shortfall of class <em>c</em> evicts one unguarded frame of <em>c</em>, in tier order (combined
 * record pages, HOT leaves, record fragments, native HOT fragments), and nothing else: frames of
 * other classes and the heap caches stay. A byte shortfall evicts frames up to the shortfall
 * rounded up to a batch, every frame cache giving in proportion to the frame bytes it holds, and
 * leaves the heap caches alone: they hold no frame. Each relief is logged with the shortfall kind,
 * its amount, the requesting class and the bytes each frame cache freed.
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

    // A share of zero is the documented way to switch compact retention off: no half to relieve.
    final HeapCacheBudget noShare = new HeapCacheBudget(Runtime.getRuntime().maxMemory(),
        name -> BufferManagerImpl.HOT_HEAP_CACHE_BYTES_PROPERTY.equals(name)
            ? "0"
            : null);
    try (BufferManagerImpl withoutCompactHalf = new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 4, 4, 4, noShare)) {
      assertEquals(0L, withoutCompactHalf.getHeapHOTLeafFragmentCacheMaxWeightBytes(),
          "a zero share leaves no compact half");
      assertSame(fixtureRelief, CompactImagePool.engineRelief(),
          "a half that can hold no compact image must not take over as the pool's relief");
    }
    assertSame(fixtureRelief, CompactImagePool.engineRelief(),
        "and closing it must leave the relief of the manager that owns one");
  }

  /**
   * A share below the pool's slab unit is reported once at startup with the three numbers that
   * produced it: the share in effect, the value requested through
   * {@code sirix.hotHeapCache.maxBytes}, and the heap-cache ceiling for HOT images. Either one can be
   * the binding limit - {@code HeapCacheBudget} takes the smaller - so the line reports both instead
   * of blaming one of them. The shares themselves come from the documented policy of
   * {@link HeapCacheBudget}: an envelope of half the heap, an eighth of it for HOT images, which is
   * 131,072 B for the 2 MiB heap here and below the 262,144 B slab unit however it is configured.
   */
  @Test
  @DisplayName("MEM-301: the compact-share warning prints the share, the requested value and the ceiling")
  void theCompactShareWarningPrintsTheShareTheRequestAndTheCeiling() {
    final String unset = compactShareWarning(null);
    assertTrue(unset.contains("131072 B"), "the share in effect and the ceiling behind it: " + unset);
    assertTrue(unset.contains(BufferManagerImpl.HOT_HEAP_CACHE_BYTES_PROPERTY + "=not set"),
        "an unset request is named as unset, not as a byte count: " + unset);
    assertFalse(unset.contains("-1"), "the unset sentinel is never printed as a share: " + unset);

    final String met = compactShareWarning("131072");
    assertTrue(met.contains(BufferManagerImpl.HOT_HEAP_CACHE_BYTES_PROPERTY + "=131072"), met);
    assertTrue(met.contains(HeapCacheBudget.MAX_BYTES_PROPERTY),
        "a request the ceiling meets exactly rises only with the ceiling: " + met);

    final String below = compactShareWarning("100000");
    assertTrue(below.contains("100000 B"), "a request below the ceiling is the share in effect: " + below);
    assertTrue(below.contains("131072 B"), "and the ceiling it stayed under is still reported: " + below);

    final String overridden = compactShareWarning("10000000");
    assertTrue(overridden.contains("10000000 B"), "a request the ceiling cut down is still printed: " + overridden);
    assertTrue(overridden.contains("131072 B"), "beside the ceiling that cut it down: " + overridden);
  }

  /** The one startup warning of a manager whose hot-image share cannot fund a slab. */
  private static String compactShareWarning(final String configured) {
    final HeapCacheBudget tinyHeap = new HeapCacheBudget(2L << 20,
        name -> BufferManagerImpl.HOT_HEAP_CACHE_BYTES_PROPERTY.equals(name)
            ? configured
            : null);
    final Logger logger = (Logger) LoggerFactory.getLogger(BufferManagerImpl.class);
    final ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    logger.addAppender(log);
    try (BufferManagerImpl manager = new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 4, 4, 4, tinyHeap)) {
      assertNotNull(manager.getHOTLeafFragmentCache());
      final List<String> warnings = log.list.stream()
                                            .filter(event -> event.getLevel() == Level.WARN)
                                            .map(ILoggingEvent::getFormattedMessage)
                                            .toList();
      assertEquals(1, warnings.size(), "a share that funds no slab is reported exactly once: " + warnings);
      return warnings.getFirst();
    } finally {
      logger.detachAppender(log);
      log.stop();
    }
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
  @DisplayName("MEM-202: a byte shortfall evicts frames, whatever the class, and leaves the heap caches alone")
  void aByteShortfallEvictsFramesAndKeepsTheHeapCaches() {
    final FramePageStub record = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(recordPages);
    final FramePageStub otherClass = FramePageStub.ofFrame(2, FOUR_KIB).cachedIn(recordPages);
    final PageReference heapPage = cachedHeapPage();

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, SIXTY_FOUR_KIB);

    assertTrue(record.isClosed());
    assertTrue(otherClass.isClosed(), "every class is eligible: the allocator moves the freed budget across classes");
    assertNotNull(manager.getPageCache().get(heapPage), "a heap page holds no frame, so evicting it relieves nothing");
  }

  @Test
  @DisplayName("MEM-202: a request without a frame class is relieved by its byte shortfall")
  void aRequestWithoutAFrameClassIsRelievedByBytes() {
    final FramePageStub record = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(recordPages);

    fire(FrameSlotAllocator.NO_FRAME_CLASS, FrameSlotAllocator.ShortfallKind.BYTES, 1L);

    assertTrue(record.isClosed());
  }

  @Test
  @DisplayName("MEM-202: a shortfall beyond every unguarded frame evicts them all and nothing guarded")
  void aShortfallBeyondEveryUnguardedFrameEvictsThemAll() {
    final FramePageStub record = FramePageStub.ofFrame(1, SIXTY_FOUR_KIB).cachedIn(recordPages);
    final FramePageStub guardedRecord = FramePageStub.ofFrame(2, SIXTY_FOUR_KIB).guarded().cachedIn(recordPages);
    final FramePageStub hotLeaf = FramePageStub.ofFrame(3, SIXTY_FOUR_KIB).cachedIn(hotLeaves);
    final FramePageStub fragment = FramePageStub.ofFrame(4, SIXTY_FOUR_KIB).cachedIn(fragments);
    final FramePageStub hotFragment = FramePageStub.ofFrame(5, SIXTY_FOUR_KIB).cachedIn(hotFragments);

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, Long.MAX_VALUE);

    assertTrue(record.isClosed() && hotLeaf.isClosed() && fragment.isClosed() && hotFragment.isClosed());
    assertFalse(guardedRecord.isClosed());
  }

  private static int closed(final FramePageStub[] pages) {
    int closed = 0;
    for (final FramePageStub page : pages) {
      if (page.isClosed()) {
        closed++;
      }
    }
    return closed;
  }

  private FramePageStub[] fill(final ShardedPageCache<CacheablePage> cache, final int firstKey, final int count) {
    final FramePageStub[] pages = new FramePageStub[count];
    for (int i = 0; i < count; i++) {
      pages[i] = FramePageStub.ofFrame(firstKey + i, SIXTY_FOUR_KIB).cachedIn(cache);
    }
    return pages;
  }

  private static void assertWithinOneFrameOfShare(final String cache, final int closed, final double share) {
    assertTrue(Math.abs(closed - share) <= 1.0, cache + " gave " + closed + " frames, its share is " + share);
  }

  @ParameterizedTest
  @CsvSource({"1,32", "2097151,32", "2097152,32", "2097153,64"})
  @DisplayName("MEM-202: relief stops at the shortfall rounded up to whole batches, whichever caches give")
  void byteReliefStopsAtTheShortfallRoundedUpToABatch(final long shortfall, final int framesOwed) {
    // 104 frames of one size: a batch is 32 of them, and no eviction can overshoot it.
    final FramePageStub[] records = fill(recordPages, 1_000, 8);
    final FramePageStub[] leaves = fill(hotLeaves, 2_000, 80);
    final FramePageStub[] recordFragments = fill(fragments, 3_000, 8);
    final FramePageStub[] nativeFragments = fill(hotFragments, 4_000, 8);

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, shortfall);

    assertEquals(framesOwed, closed(records) + closed(leaves) + closed(recordFragments) + closed(nativeFragments),
        "the frames freed cover the rounded shortfall and no more");
    assertWithinOneFrameOfShare("record pages", closed(records), framesOwed * 8 / 104.0);
    assertWithinOneFrameOfShare("HOT leaves", closed(leaves), framesOwed * 80 / 104.0);
    assertWithinOneFrameOfShare("record fragments", closed(recordFragments), framesOwed * 8 / 104.0);
    assertWithinOneFrameOfShare("native HOT fragments", closed(nativeFragments), framesOwed * 8 / 104.0);
  }

  @Test
  @DisplayName("MEM-202: a large cache gives most of a batch and a small one keeps most of its frames")
  void everyCacheGivesItsShareOfABatch() {
    // 80 frames; of a batch of 32 the record fragments hold three fifths and owe 19.2, the native HOT
    // fragments a fifth and owe 6.4, the record pages and the HOT leaves a tenth each and owe 3.2.
    final FramePageStub[] records = fill(recordPages, 1_000, 8);
    final FramePageStub[] leaves = fill(hotLeaves, 2_000, 8);
    final FramePageStub[] recordFragments = fill(fragments, 3_000, 48);
    final FramePageStub[] nativeFragments = fill(hotFragments, 4_000, 16);

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, 1L);

    assertEquals(32, closed(records) + closed(leaves) + closed(recordFragments) + closed(nativeFragments));
    assertWithinOneFrameOfShare("record pages", closed(records), 3.2);
    assertWithinOneFrameOfShare("HOT leaves", closed(leaves), 3.2);
    assertWithinOneFrameOfShare("record fragments", closed(recordFragments), 19.2);
    assertWithinOneFrameOfShare("native HOT fragments", closed(nativeFragments), 6.4);
  }

  @Test
  @DisplayName("MEM-202: what one fragment cache cannot give, because it is guarded, the other gives")
  void theFragmentCachesCoverForEachOther() {
    // 40 frames of 64 KiB in each fragment cache: equal weights, so each owes half of the 2 MiB batch.
    final FramePageStub[] guarded = new FramePageStub[40];
    final FramePageStub[] free = new FramePageStub[40];
    for (int i = 0; i < 40; i++) {
      guarded[i] = FramePageStub.ofFrame(100 + i, SIXTY_FOUR_KIB).guarded().cachedIn(fragments);
      free[i] = FramePageStub.ofFrame(200 + i, SIXTY_FOUR_KIB).cachedIn(hotFragments);
    }

    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, 1L);

    assertEquals(40 * SIXTY_FOUR_KIB, fragments.getCurrentWeightBytes(), "a guarded entry is never evicted");
    assertEquals(8 * SIXTY_FOUR_KIB, hotFragments.getCurrentWeightBytes(), "the whole batch of 32 frames is covered");

    // And the other way round: now the record fragments can give and the native HOT fragments cannot.
    for (int i = 0; i < 40; i++) {
      guarded[i].releaseGuard();
      if (!free[i].isClosed()) {
        free[i].guarded();
      }
    }
    fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.BYTES, 1L);

    assertEquals(8 * SIXTY_FOUR_KIB, hotFragments.getCurrentWeightBytes());
    assertEquals(8 * SIXTY_FOUR_KIB, fragments.getCurrentWeightBytes());
  }

  @Test
  @DisplayName("MEM-402: the pressure log names the shortfall kind, amount, requesting class and bytes freed per tier")
  void theReliefIsLogged() {
    // A different number of 64 KiB frames in every cache: what a relief frees then differs from cache
    // to cache and from what each cache still holds.
    fill(recordPages, 1_000, 41);
    fill(hotLeaves, 2_000, 24);
    fill(fragments, 3_000, 16);
    fill(hotFragments, 4_000, 8);
    final long[] before = new long[4];
    final Logger logger = (Logger) LoggerFactory.getLogger(BufferManagerImpl.class);
    final Level previous = logger.getLevel();
    final ListAppender<ILoggingEvent> log = new ListAppender<>();
    log.start();
    logger.addAppender(log);
    logger.setLevel(Level.DEBUG);
    try {
      fire(SIXTY_FOUR, FrameSlotAllocator.ShortfallKind.SLOTS, 1L);
      before[0] = recordPages.getCurrentWeightBytes();
      before[1] = fragments.getCurrentWeightBytes();
      before[2] = hotLeaves.getCurrentWeightBytes();
      before[3] = hotFragments.getCurrentWeightBytes();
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
    final long fromRecordPages = before[0] - recordPages.getCurrentWeightBytes();
    final long fromFragments = before[1] - fragments.getCurrentWeightBytes();
    final long fromHotLeaves = before[2] - hotLeaves.getCurrentWeightBytes();
    final long fromHotFragments = before[3] - hotFragments.getCurrentWeightBytes();
    assertEquals(32 * SIXTY_FOUR_KIB, fromRecordPages + fromFragments + fromHotLeaves + fromHotFragments,
        "one batch of 2 MiB");
    assertEquals(4L, LongStream.of(fromRecordPages, fromFragments, fromHotLeaves, fromHotFragments).distinct().count(),
        "every cache must free a different amount, or a swapped figure in the log goes unnoticed");
    assertEquals("Allocator pressure relieved: BYTES shortfall of 196608 for frame class 4; freed recordPage "
        + fromRecordPages + " B, fragment " + fromFragments + " B, hotLeaf " + fromHotLeaves + " B, hotFragment "
        + fromHotFragments + " B", relieved.get(1));
  }
}
