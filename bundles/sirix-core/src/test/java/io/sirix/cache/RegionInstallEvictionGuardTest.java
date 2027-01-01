package io.sirix.cache;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.FrameSlotAllocator.FrameSlot;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.node.json.ObjectNode;
import io.sirix.node.json.ObjectNamedBooleanNode;
import io.sirix.node.json.ObjectNamedNumberNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.pax.RegionTable;
import io.sirix.page.pax.RecordOrdinalRegion;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.StringRegion;
import io.sirix.page.pax.BooleanRegion;
import io.sirix.page.pax.StringDictSketch;
import io.sirix.settings.Fixed;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.concurrent.Callable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.doAnswer;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Isolated
final class RegionInstallEvictionGuardTest {
  private static final LongHashFunction HASH = LongHashFunction.xx3();
  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  enum Derivation {
    NUMBER(RegionTable.KIND_NUMBER), STRING(RegionTable.KIND_STRING), NAMES(
        RegionTable.KIND_OBJECT_KEY_NAMEKEY), BOOLEAN(
            RegionTable.KIND_BOOLEAN), DOUBLE(RegionTable.KIND_DOUBLE), ENSURE_NUMBER(RegionTable.KIND_NUMBER);

    final byte kind;

    Derivation(final byte kind) {
      this.kind = kind;
    }

    void install(final KeyValueLeafPage page) {
      if (this == ENSURE_NUMBER) {
        page.ensureNumberRegion();
      } else {
        page.ensureRegionsFor(RegionTable.maskOf(kind));
      }
    }
  }

  private static PageReference key() {
    return new PageReference().setKey(1).setDatabaseId(0).setResourceId(0);
  }

  private static KeyValueLeafPage records(final Arena arena) {
    final KeyValueLeafPage page = new KeyValueLeafPage(0L, IndexType.DOCUMENT,
        new ResourceConfiguration.Builder("region-refusal").build(), 1, arena.allocate(65536), null);
    final ObjectNamedNumberNode number =
        new ObjectNamedNumberNode(0L, NULL_KEY, NULL_KEY, NULL_KEY, 11, -1L, 0, 0, 0L, 42L, HASH, (byte[]) null);
    number.setWriteSingleton(true);
    page.serializeNewRecord(number, 0L, 0);
    final ObjectNamedStringNode string = new ObjectNamedStringNode(1L, NULL_KEY, NULL_KEY, NULL_KEY, 12, -1L, 0, 0, 0L,
        "value".getBytes(StandardCharsets.UTF_8), HASH, (byte[]) null, false, null);
    string.setWriteSingleton(true);
    page.serializeNewRecord(string, 1L, 1);
    final ObjectNamedBooleanNode bool =
        new ObjectNamedBooleanNode(2L, NULL_KEY, NULL_KEY, NULL_KEY, 13, -1L, 0, 0, 0L, true, HASH, (byte[]) null);
    bool.setWriteSingleton(true);
    page.serializeNewRecord(bool, 2L, 2);
    final ObjectNamedNumberNode decimal =
        new ObjectNamedNumberNode(3L, NULL_KEY, NULL_KEY, NULL_KEY, 14, -1L, 0, 0, 0L, 3.25, HASH, (byte[]) null);
    decimal.setWriteSingleton(true);
    page.serializeNewRecord(decimal, 3L, 3);
    return page;
  }

  /** The public region request brings its documented companion columns and alignment certificate. */
  @Test
  void requestedCompanionColumnsPreserveOneObjectsThreeFields() {
    try (Arena arena = Arena.ofConfined();
        KeyValueLeafPage page = new KeyValueLeafPage(0L, IndexType.DOCUMENT,
            new ResourceConfiguration.Builder("companion-regions").build(), 1, arena.allocate(65536), null)) {
      final ObjectNode object =
          new ObjectNode(0L, NULL_KEY, 0, 0, NULL_KEY, NULL_KEY, 1L, 3L, 3L, 3L, 0L, HASH, (byte[]) null);
      object.setWriteSingleton(true);
      page.serializeNewRecord(object, 0L, 0);
      final ObjectNamedNumberNode number =
          new ObjectNamedNumberNode(1L, 0L, 2L, NULL_KEY, 11, -1L, 0, 0, 0L, 42L, HASH, (byte[]) null);
      number.setWriteSingleton(true);
      page.serializeNewRecord(number, 1L, 1);
      final ObjectNamedStringNode string = new ObjectNamedStringNode(2L, 0L, 3L, 1L, 12, -1L, 0, 0, 0L,
          "value".getBytes(StandardCharsets.UTF_8), HASH, (byte[]) null, false, null);
      string.setWriteSingleton(true);
      page.serializeNewRecord(string, 2L, 2);
      final ObjectNamedBooleanNode bool =
          new ObjectNamedBooleanNode(3L, 0L, NULL_KEY, 2L, 13, -1L, 0, 0, 0L, true, HASH, (byte[]) null);
      bool.setWriteSingleton(true);
      page.serializeNewRecord(bool, 3L, 3);

      page.ensureRegionsFor(
          RegionTable.maskOf(RegionTable.KIND_NUMBER_ZONEMAP) | RegionTable.maskOf(RegionTable.KIND_STRING_DICT_SKETCH)
              | RegionTable.maskOf(RegionTable.KIND_RECORD_ORDINAL));
      assertNotNull(page.regionPayload(RegionTable.KIND_NUMBER_ZONEMAP));
      final NumberRegion.Header numbers = page.getNumberRegionHeader();
      assertNotNull(numbers);
      assertEquals(1, numbers.count);
      assertEquals(42L, NumberRegion.decodeValueAt(page.getNumberRegionPayload(), numbers, 0));
      final MemorySegment sketch = page.regionPayload(RegionTable.KIND_STRING_DICT_SKETCH);
      assertNotNull(sketch);
      assertTrue(StringDictSketch.mayContain(sketch, "value".getBytes(StandardCharsets.UTF_8)));
      final RecordOrdinalRegion.Header ordinals =
          new RecordOrdinalRegion.Header().parseInto(page.regionPayload(RegionTable.KIND_RECORD_ORDINAL));
      assertNotNull(ordinals);
      assertEquals(3, ordinals.okCount);
      assertEquals(1, ordinals.recordCount);
      for (int field = 0; field < 3; field++) {
        assertEquals(0,
            RecordOrdinalRegion.ordinalAt(page.regionPayload(RegionTable.KIND_RECORD_ORDINAL), ordinals, field));
      }
    }
  }

  /** A builder which loses a concurrent install must return the column already installed. */
  @ParameterizedTest
  @EnumSource(value = Derivation.class, names = {"NUMBER", "STRING", "BOOLEAN"})
  void concurrentGettersBothReturnTheirColumns(final Derivation derivation) throws Exception {
    try (Arena arena = Arena.ofShared();
        KeyValueLeafPage page = spy(records(arena));
        var threads = Executors.newFixedThreadPool(2)) {
      final AtomicInteger releases = new AtomicInteger();
      doAnswer(invocation -> {
        invocation.callRealMethod();
        final int release = releases.incrementAndGet();
        if (release <= 2) {
          synchronized (page) {
            if (release == 1) {
              final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
              while (releases.get() < 2) {
                final long remaining = deadline - System.nanoTime();
                assertTrue(remaining > 0, "both walks must finish before either installs");
                TimeUnit.NANOSECONDS.timedWait(page, remaining);
              }
            } else {
              page.notifyAll();
            }
          }
        }
        return null;
      }).when(page).releaseGuard();
      final Callable<Object> read = () -> switch (derivation) {
        case NUMBER -> page.getNumberRegionHeader();
        case STRING -> page.getStringRegionHeader();
        case BOOLEAN -> page.getBooleanRegionPayload();
        default -> throw new AssertionError(derivation);
      };
      final var first = threads.submit(read);
      final var second = threads.submit(read);
      final Object[] results = {first.get(20, TimeUnit.SECONDS), second.get(20, TimeUnit.SECONDS)};
      for (final Object result : results) {
        assertNotNull(result, "both callers must observe the one value in their requested column");
        final int count = switch (derivation) {
          case NUMBER -> ((NumberRegion.Header) result).count;
          case STRING -> ((StringRegion.Header) result).count;
          case BOOLEAN -> new BooleanRegion.Header().parseInto((MemorySegment) result).count;
          default -> throw new AssertionError(derivation);
        };
        assertEquals(1, count);
      }
      assertEquals(0, page.getGuardCount());
    }
  }

  /** MEM-202: a completed negative derivation is a lock-free resident-page hit. */
  @ParameterizedTest
  @EnumSource(Derivation.class)
  void repeatedNegativeDerivationDoesNotWaitForThePageMonitor(final Derivation derivation) throws Exception {
    try (Arena arena = Arena.ofShared();
        KeyValueLeafPage page = new KeyValueLeafPage(0L, IndexType.DOCUMENT,
            new ResourceConfiguration.Builder("negative-region").build(), 1, arena.allocate(65536), null);
        var threads = Executors.newFixedThreadPool(2)) {
      derivation.install(page);
      assertNull(page.regionPayload(derivation.kind));
      final CountDownLatch held = new CountDownLatch(1);
      final CountDownLatch release = new CountDownLatch(1);
      final var holder = threads.submit(() -> {
        synchronized (page) {
          held.countDown();
          try {
            assertTrue(release.await(20, TimeUnit.SECONDS));
          } catch (final InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
          }
        }
      });
      try {
        assertTrue(held.await(20, TimeUnit.SECONDS));
        threads.submit(() -> derivation.install(page)).get(5, TimeUnit.SECONDS);
      } finally {
        release.countDown();
      }
      holder.get(20, TimeUnit.SECONDS);
      assertNull(page.regionPayload(derivation.kind));
    }
  }

  @Test
  void lazyBooleanGetterReturnsItsNewlyBuiltColumn() {
    try (Arena arena = Arena.ofConfined(); KeyValueLeafPage page = records(arena)) {
      assertNotNull(page.getBooleanRegionPayload());
      assertEquals(0, page.getGuardCount());
    }
  }

  @Test
  void anAllDoublePageKeepsItsDoubleColumnWithoutALongColumn() {
    try (Arena arena = Arena.ofConfined();
        KeyValueLeafPage page = new KeyValueLeafPage(0L, IndexType.DOCUMENT,
            new ResourceConfiguration.Builder("double-region").build(), 1, arena.allocate(65536), null)) {
      final ObjectNamedNumberNode decimal =
          new ObjectNamedNumberNode(0L, NULL_KEY, NULL_KEY, NULL_KEY, 14, -1L, 0, 0, 0L, 3.25, HASH, (byte[]) null);
      decimal.setWriteSingleton(true);
      page.serializeNewRecord(decimal, 0L, 0);
      assertNull(page.getNumberRegionHeader());
      assertNotNull(page.regionPayload(RegionTable.KIND_DOUBLE));
    }
  }

  @ParameterizedTest
  @EnumSource(Derivation.class)
  void realRefusalDuringInstallCannotEvictItsOwnPage(final Derivation derivation) {
    assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
      final FrameSlotAllocator frames = FrameSlotAllocator.getInstance();
      frames.init(2L << 30);
      final long activeBefore = frames.getActiveMemoryBytes();
      try (Arena arena = Arena.ofConfined()) {
        final KeyValueLeafPage page = records(arena);
        final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(0);
        cache.put(key(), page);
        try (SaturatedPool full = new SaturatedPool(frames, 4096)) {
          final AtomicInteger refusals = new AtomicInteger();
          final AtomicReference<Throwable> failure = new AtomicReference<>();
          FrameSlotAllocator.setPressureListener((kind, amount, requestedClass) -> {
            try {
              refusals.incrementAndGet();
              assertTrue(Thread.holdsLock(page), "the real builder allocates under its page monitor");
              assertEquals(0L, cache.evictBytesUnderPressure(1), "MEM-202: the installing page is guarded");
              assertSame(page, cache.get(key()));
              assertFalse(page.isClosed(), "self-relief must never close the installing page");
            } catch (final Throwable caught) {
              failure.compareAndSet(null, caught);
            } finally {
              full.releaseReservation();
            }
          });
          derivation.install(page);
          assertNull(failure.get(), () -> "refusal violated MEM-202: " + failure.get());
          assertEquals(1, refusals.get(), "the builder must reach the allocator's real refusal path");
          assertFalse(page.isClosed());
          assertNotNull(page.regionPayload(derivation.kind), "the requested column is installed");
          assertEquals(0, page.getGuardCount(), "the install releases its guard");
        } finally {
          cache.clear();
          page.close();
        }
      }
      // Less than before is no leak: what an earlier test class left behind may be released meanwhile.
      assertTrue(frames.getActiveMemoryBytes() <= activeBefore, "no payload frame outlives its table owner");
    });
  }

  @Test
  void realRefusalDuringHotSlotGrowthCannotEvictItsOwnLeaf() {
    assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
      final FrameSlotAllocator frames = FrameSlotAllocator.getInstance();
      frames.init(2L << 30);
      final long activeBefore = frames.getActiveMemoryBytes();
      try (Arena arena = Arena.ofConfined()) {
        final HOTLeafPage leaf =
            new HOTLeafPage(1L, 1, IndexType.PATH, arena.allocate(4096), null, new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
        final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(0);
        cache.put(key(), leaf);
        try (SaturatedPool full = new SaturatedPool(frames, HOTLeafPage.DEFAULT_SIZE)) {
          final AtomicInteger refusals = new AtomicInteger();
          final AtomicReference<Throwable> failure = new AtomicReference<>();
          FrameSlotAllocator.setPressureListener((kind, amount, requestedClass) -> {
            try {
              refusals.incrementAndGet();
              assertTrue(Thread.holdsLock(leaf));
              assertEquals(0L, cache.evictBytesUnderPressure(1));
              assertSame(leaf, cache.get(key()));
              assertFalse(leaf.isClosed());
            } catch (final Throwable caught) {
              failure.compareAndSet(null, caught);
            } finally {
              full.releaseReservation();
            }
          });
          assertTrue(leaf.put(new byte[] {1}, new byte[] {2}));
          assertNull(failure.get(), () -> "slot growth violated MEM-202: " + failure.get());
          assertEquals(1, refusals.get());
          assertFalse(leaf.isClosed());
          assertEquals(0, leaf.getGuardCount());
        } finally {
          cache.clear();
          leaf.close();
        }
      }
      assertEquals(activeBefore, frames.getActiveMemoryBytes());
    });
  }

  private static final class SaturatedPool implements AutoCloseable {
    private final FrameSlotAllocator frames;
    private final FrameSlotAllocator.PressureListener previous = FrameSlotAllocator.pressureListener();
    private final List<FrameSlot> held = new ArrayList<>();
    private long reservation;

    SaturatedPool(final FrameSlotAllocator frames, final int size) {
      this.frames = frames;
      reservation = FrameBudgetOracle.scratchCommitLimit(frames) - frames.nonExecutionCommittedBytes();
      assertTrue(frames.reserveScratchCommittedBytes(reservation));
      final int classIdx = FrameSlotAllocator.indexForSize(size);
      for (int i = 0; i <= frames.slotCount(classIdx); i++) {
        final FrameSlot slot = frames.allocateSlot(size);
        if (slot == null) {
          return;
        }
        held.add(slot);
      }
      throw new AssertionError("the reserved budget must refuse another frame");
    }

    void releaseReservation() {
      if (reservation != 0) {
        frames.refundCommittedBytes(reservation);
        reservation = 0;
      }
    }

    @Override
    public void close() {
      FrameSlotAllocator.setPressureListener(previous);
      releaseReservation();
      for (final FrameSlot slot : held) {
        slot.close();
      }
    }
  }
}
