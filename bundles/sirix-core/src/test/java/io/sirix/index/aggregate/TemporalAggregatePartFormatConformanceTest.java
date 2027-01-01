package io.sirix.index.aggregate;

import io.sirix.index.aggregate.TemporalAggregatePartImage.Candidate;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Change;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Entry;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Lane;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Node;
import io.sirix.index.changelog.TemporalAggregateCatchUpBudget.Budget;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The stored bytes of aggregate parts, their limits, and the refusal of damaged ones. */
final class TemporalAggregatePartFormatConformanceTest {
  private static final Lane ALL = new Lane(true, true);
  private static final Lane SUM = new Lane(true, false);
  private static final Lane EXTREMA = new Lane(false, true);
  /** Bytes in front of the endpoints of a part without lanes whose counts take one bit. */
  private static final int HEADER = 10;

  /**
   * One record [10, 20) with the value 7 in a lane with a sum and extrema.
   *
   * <p>
   * Kind 1, height 8, one lane. Nine octets: shift 1, coordinates 3 bits (5 and 10 from the base 5),
   * record counts 1 bit (1, 0), no missing value, sums 3 bits (7, 0), identities 7 bits (8, 33, 67,
   * 68, 133 from the base 8), vector sizes 1 bit, and no bit for the one value 7 and its excess count
   * 0. Eleven numbers: 2 endpoints, 5 nodes, 0 vector bits, the bases 5, 0, 0, 0, 0, 8, 7 (stored as
   * 14) and 0. Their lengths are 1 1 0 1 0 0 0 0 1 1 0, two in a byte, the first in its low half.
   * Then the numbers that have a byte, then the packed tables.
   */
  private static final String TREE =
      "01 08 01" + "01 03 01 00 03 07 01 00 00" + "11 10 00 00 11 00" + "02 05 05 08 0e" + "e8034094e9ec803c601f08";
  /**
   * The value 5 of the interval [10, 20) replaced by 9, in a lane with extrema only.
   *
   * <p>
   * Kind 2, height 8, one lane. Six octets: shift 1, coordinates 3 bits, no bit for the record counts
   * and the missing values, which stay 0, then 2 candidates with values of 3 bits (5 and 9 from the
   * base 5). Five numbers: 2 endpoints and the bases 5, 0, 0 and 5 (stored as 10), with the lengths 1
   * 1 0 0 1.
   */
  private static final String CANDIDATES = "02 08 01" + "01 03 00 00 02 03" + "11 00 01" + "02 05 0a" + "a82801";
  /**
   * A tree part of two lanes, the first with a sum and extrema, the second with a sum: eleven octets
   * and the lengths of fourteen numbers, all of them 0.
   */
  private static final String EMPTY = "01 31 02" + "00".repeat(11) + "00".repeat(7);

  static TemporalAggregateParts parts(final int height, final List<Lane> lanes) {
    final List<TemporalAggregateSpec.Lane> declared = new ArrayList<>();
    for (int lane = 0; lane < lanes.size(); lane++) {
      declared.add(new TemporalAggregateSpec.Lane(lane + 1, -1, TemporalAggregateSpec.COUNT | (lanes.get(lane).sum()
          ? TemporalAggregateSpec.SUM
          : 0)
          | (lanes.get(lane).extrema()
              ? TemporalAggregateSpec.MIN | TemporalAggregateSpec.MAX
              : 0)));
    }
    return new TemporalAggregateParts(new TemporalAggregateSpec(0, List.of(0), declared), height);
  }

  /** Holds the chunks of the parts 1, 2 and so on, and no others, as the page store does. */
  static TemporalAggregateParts.Store store(final byte[]... stored) {
    return (part, chunk) -> {
      final byte[] bytes = stored[(int) part - 1];
      return chunk < TemporalAggregateParts.chunkCount(bytes.length)
          ? TemporalAggregateParts.chunk(bytes, chunk)
          : null;
    };
  }

  /** The same store, which also lends the first chunk of a part in memory outside the heap. */
  static Lending lending(final byte[]... stored) {
    return new Lending(stored);
  }

  /**
   * Lends first chunks as the page store does. Content given to {@link #changeHands} is lent first,
   * one for each call, and denied afterwards: a leaf that was given to other content while it was
   * read.
   */
  static final class Lending implements TemporalAggregateParts.LendingStore {
    private final byte[][] stored;
    private final ArrayDeque<byte[]> others = new ArrayDeque<>();
    private boolean other;
    private int lent;

    private Lending(final byte[][] stored) {
      this.stored = stored;
    }

    Lending changeHands(final byte[] content, final int times) {
      for (int i = 0; i < times; i++) {
        others.add(content);
      }
      return this;
    }

    int lent() {
      return lent;
    }

    @Override
    public byte[] read(final long part, final int chunk) {
      final byte[] bytes = stored[(int) part - 1];
      return chunk < TemporalAggregateParts.chunkCount(bytes.length)
          ? TemporalAggregateParts.chunk(bytes, chunk)
          : null;
    }

    @Override
    public MemorySegment lend(final long part) {
      lent++;
      final byte[] content = others.poll();
      other = content != null;
      final byte[] bytes = other
          ? content
          : TemporalAggregateParts.chunk(stored[(int) part - 1], 0);
      final MemorySegment segment = Arena.ofAuto().allocate(bytes.length);
      MemorySegment.copy(bytes, 0, segment, ValueLayout.JAVA_BYTE, 0, bytes.length);
      return segment;
    }

    @Override
    public boolean lentIsStored() {
      return !other;
    }
  }

  private static AggregateSummary point(final TemporalAggregateParts parts, final long point, final byte[]... stored) {
    final long[] ids = new long[stored.length];
    Arrays.setAll(ids, index -> index + 1L);
    return parts.point(store(stored), ids, point);
  }

  private static byte[] hex(final String text) {
    return HexFormat.of().parseHex(text.replace(" ", ""));
  }

  @Test
  @Verifies("FMT-601")
  void treePartBytesArePinned() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    final TemporalAggregateParts.Builder builder = parts.builder();
    builder.add(10, 20, new long[] {7}, 1, 1);
    assertEquals(HexFormat.of().formatHex(hex(TREE)), HexFormat.of().formatHex(builder.encode(true)));
    // 4 for the header, 2 endpoints with 5 numbers, 5 nodes with 4 and one shared vector entry with 2.
    assertEquals(4 + 2 * 5 + 5 * 4 + 2, builder.weight());
    for (int point = 0; point < 256; point++) {
      final AggregateSummary answer = point(parts, point, hex(TREE));
      final boolean live = 10 <= point && point < 20;
      assertEquals(live
          ? 1
          : 0, answer.count());
      assertEquals(BigInteger.valueOf(live
          ? 7
          : 0), answer.sum(0));
      assertEquals(live
          ? 7
          : Long.MAX_VALUE, answer.min(0));
      assertEquals(live
          ? 7
          : Long.MIN_VALUE, answer.max(0));
    }
  }

  @Test
  @Verifies("FMT-601")
  void candidatePartBytesArePinned() {
    final TemporalAggregateParts parts = parts(8, List.of(EXTREMA));
    final TemporalAggregateParts.Builder initial = parts.builder();
    initial.add(10, 20, new long[] {5}, 1, 1);
    final TemporalAggregateParts.Builder builder = parts.builder();
    builder.add(10, 20, new long[] {9}, 1, 1);
    builder.add(10, 20, new long[] {5}, 1, -1);
    assertEquals(HexFormat.of().formatHex(hex(CANDIDATES)), HexFormat.of().formatHex(builder.encode(false)));
    // 4 for the header, 2 endpoints with 3 numbers, 2 for the lane and 2 candidates with 4.
    assertEquals(4 + 2 * 3 + 2 + 2 * 4, builder.weight());
    final byte[] first = initial.encode(true);
    assertEquals(9, point(parts, 10, first, hex(CANDIDATES)).min(0));
    assertEquals(9, point(parts, 19, first, hex(CANDIDATES)).max(0));
    assertEquals(0, point(parts, 20, first, hex(CANDIDATES)).count());
  }

  @Test
  @Verifies("FMT-601")
  void aPartWithoutContentHasOnlyItsHeader() {
    final TemporalAggregateParts parts = parts(49, List.of(ALL, SUM));
    final TemporalAggregateParts.Builder builder = parts.builder();
    builder.add(3, 9, new long[] {4, 5}, 3, 1);
    builder.add(3, 9, new long[] {4, 5}, 3, -1);
    assertEquals(HexFormat.of().formatHex(hex(EMPTY)), HexFormat.of().formatHex(builder.encode(true)));
    assertEquals(0, point(parts, 5, hex(EMPTY)).count());
    final TemporalAggregateParts.Builder folded = parts.builder();
    folded.merge(store(hex(EMPTY)), 1);
    assertArrayEquals(hex(EMPTY), folded.encode(true));
    // Without an extrema lane a tree part has neither the numbers nor the octets of nodes and vectors.
    assertEquals("010801" + "00".repeat(5) + "00".repeat(3),
        HexFormat.of().formatHex(parts(8, List.of(SUM)).builder().encode(true)));
    assertEquals("010801" + "00".repeat(4) + "00".repeat(2),
        HexFormat.of().formatHex(parts(8, List.of(new Lane(false, false))).builder().encode(true)));
    // Without lanes it is the shortest part there is, the eight bytes that every part has: it is read
    // and folded like any other.
    final TemporalAggregateParts counting = parts(8, List.of());
    final byte[] shortest = counting.builder().encode(true);
    assertEquals("010800" + "00".repeat(3) + "00".repeat(2), HexFormat.of().formatHex(shortest));
    assertEquals(0, point(counting, 5, shortest).count());
    assertEquals(0, counting.point(lending(shortest), new long[] {1}, 5, null, 0, 0, 0).count());
    final TemporalAggregateParts.Builder taken = counting.builder();
    taken.merge(store(shortest), 1);
    assertTrue(taken.isEmpty());
    assertArrayEquals(shortest, taken.encode(true));
  }

  /** A delta is stored only if its changes do not cancel, whichever lane they differ in. */
  @Test
  @Verifies("FMT-605")
  void aDeltaIsEmptyOnlyIfItsChangesCancelInEveryLane() {
    final TemporalAggregateParts parts = parts(8, List.of(EXTREMA, EXTREMA));
    final TemporalAggregateParts.Builder replaced = parts.builder();
    replaced.add(10, 20, new long[] {4, 6}, 3, 1);
    replaced.add(10, 20, new long[] {4, 5}, 3, -1);
    assertFalse(replaced.isEmpty());
    final TemporalAggregateParts.Builder cancelled = parts.builder();
    cancelled.add(10, 20, new long[] {4, 5}, 3, 1);
    cancelled.add(10, 20, new long[] {0, 5}, 2, 1);
    cancelled.add(10, 20, new long[] {4, 5}, 3, -1);
    assertFalse(cancelled.isEmpty());
    cancelled.add(10, 20, new long[] {0, 5}, 2, -1);
    assertTrue(cancelled.isEmpty());
  }

  /** The operand of a commit that is not folded in yet, with a value in the second lane only. */
  @Test
  @Verifies("FMT-605")
  void aTailCountsAValueInItsOwnLane() {
    final List<Lane> lanes = List.of(EXTREMA, ALL, EXTREMA);
    final TemporalAggregateParts parts = parts(8, lanes);
    final List<Change> live = List.of(new Change(10, 20, Arrays.asList(null, 5L, null), 1),
        new Change(15, 256, Arrays.asList(3L, null, 9L), 1));
    final TemporalAggregateParts.SummaryBuilder tail = parts.summaryBuilder();
    tail.add(10, 20, new long[] {0, 5, 0}, 2, 1);
    tail.add(15, 256, new long[] {3, 0, 9}, 5, 1);
    for (int point = 0; point < 256; point++) {
      assertAnswer(parts.point(store(), new long[0], point, tail.snapshot()), live, lanes, point);
    }
  }

  @Test
  @Verifies("FMT-605")
  void tailIntervalsOutsideTheDomainAreRefused() {
    final TemporalAggregateParts parts = parts(8, List.of(EXTREMA, SUM));
    final String none = "00" + "01";
    // Lane, from, length, value and count: the whole domain, then one coordinate more than it has.
    parts.summaryBuilder().merge(hex(none + "00" + "00" + "8002" + "02" + "02"), new Budget());
    for (final String damaged : List.of("00" + "01" + "8002" + "02" + "02", "00" + "00" + "8102" + "02" + "02",
        "00" + "8002" + "01" + "02" + "02", "00" + "8102" + "01" + "02" + "02", "00" + "05" + "00" + "02" + "02",
        "00" + "05" + "01" + "02" + "00", "01" + "05" + "01" + "02" + "02")) {
      final TemporalAggregateParts.SummaryBuilder tail = parts.summaryBuilder();
      final var hexValue = hex(none + damaged);
      final var budget = new Budget();
      assertThrows(IllegalStateException.class, () -> tail.merge(hexValue, budget), damaged);
    }
  }

  /** Every column at every width: the reader must not depend on the width a writer would choose. */
  @Test
  @Verifies("FMT-601")
  @Verifies("FMT-604")
  void everyWidthReadsBackInEveryColumn() {
    final List<Lane> lanes = List.of(ALL, SUM, EXTREMA);
    final List<Change> changes = new ArrayList<>();
    for (int row = 0; row < 40; row++) {
      changes.add(new Change(row * 5L, 256 - row, Arrays.asList(row % 7 - 3L, row % 3 == 0
          ? null
          : row * -11L, (long) row), 1));
    }
    final List<Change> removed = changes.subList(0, 9)
                                        .stream()
                                        .map(change -> new Change(change.from(), change.to(), change.values(), -1))
                                        .toList();
    final TemporalAggregatePartImage tree = TemporalAggregatePartImage.of(8, lanes, changes, true);
    final TemporalAggregatePartImage delta = TemporalAggregatePartImage.of(8, lanes, removed, false);
    final TemporalAggregateParts parts = parts(8, lanes);
    for (int width = 0; width <= 128; width++) {
      tree.minimumWidth = width;
      delta.minimumWidth = width;
      final byte[][] stored = {tree.encode(), delta.encode()};
      for (int point = 0; point < 256; point += 3) {
        assertAnswer(parts, stored, changes.subList(9, 40), lanes, point);
      }
      final TemporalAggregateParts.Builder folded = parts.builder();
      folded.merge(store(stored), 1);
      folded.merge(store(stored), 2);
      assertArrayEquals(TemporalAggregatePartImage.of(8, lanes, changes.subList(9, 40), true).encode(),
          folded.encode(true));
    }
  }

  static void assertAnswer(final TemporalAggregateParts parts, final byte[][] stored, final List<Change> live,
      final List<Lane> lanes, final long point) {
    assertAnswer(point(parts, point, stored), live, lanes, point);
    // The same totals asked without extrema: a part of one chunk then gives them without being opened.
    final long[] ids = new long[stored.length];
    Arrays.setAll(ids, index -> index + 1L);
    assertTotals(parts.point(store(stored), ids, point, null, TemporalAggregateParts.ALL_LANES,
        TemporalAggregateParts.ALL_LANES, 0), live, lanes, point);
    // And read where the chunk is stored, from a store that lends it.
    assertTotals(parts.point(lending(stored), ids, point, null, TemporalAggregateParts.ALL_LANES,
        TemporalAggregateParts.ALL_LANES, 0), live, lanes, point);
  }

  static void assertAnswer(final AggregateSummary answer, final List<Change> live, final List<Lane> lanes,
      final long point) {
    assertTotals(answer, live, lanes, point);
    final List<Change> hit = live.stream().filter(change -> change.from() <= point && point < change.to()).toList();
    for (int lane = 0; lane < lanes.size(); lane++) {
      final int at = lane;
      final List<Long> values = hit.stream().map(change -> change.values().get(at)).filter(Objects::nonNull).toList();
      if (lanes.get(lane).extrema()) {
        assertEquals(values.stream().min(Long::compare).orElse(Long.MAX_VALUE), answer.min(lane));
        assertEquals(values.stream().max(Long::compare).orElse(Long.MIN_VALUE), answer.max(lane));
      }
    }
  }

  /** Record count, present values and sums of an answer, whatever was asked of the extrema. */
  static void assertTotals(final AggregateSummary answer, final List<Change> live, final List<Lane> lanes,
      final long point) {
    final List<Change> hit = live.stream().filter(change -> change.from() <= point && point < change.to()).toList();
    assertEquals(hit.size(), answer.count());
    for (int lane = 0; lane < lanes.size(); lane++) {
      final int at = lane;
      final List<Long> values = hit.stream().map(change -> change.values().get(at)).filter(Objects::nonNull).toList();
      assertEquals(values.size(), answer.present(lane));
      if (lanes.get(lane).sum()) {
        assertEquals(values.stream().map(BigInteger::valueOf).reduce(BigInteger.ZERO, BigInteger::add),
            answer.sum(lane));
      }
    }
  }

  /** Sums that no short history reaches, at every width of the difference between two of them. */
  @Test
  @Verifies("FMT-601")
  @Verifies("FMT-604")
  void sumsOfEveryWidthUpTo128BitsAreExact() {
    final TemporalAggregateParts parts = parts(8, List.of(SUM));
    final BigInteger lowest = BigInteger.ONE.shiftLeft(127).negate();
    for (int width = 0; width <= 128; width++) {
      final BigInteger span = BigInteger.ONE.shiftLeft(width).subtract(BigInteger.ONE);
      for (final BigInteger base : List.of(lowest, lowest.add(BigInteger.ONE), BigInteger.TWO.negate(), BigInteger.ZERO,
          BigInteger.valueOf(Long.MAX_VALUE), lowest.negate().subtract(BigInteger.ONE).subtract(span))) {
        if (base.add(span).bitLength() > 127) {
          continue;
        }
        final TemporalAggregatePartImage image = new TemporalAggregatePartImage(8, List.of(SUM));
        for (int row = 0; row < 3; row++) {
          image.endpoints.add(10L + row);
          image.counts.add(1L);
          image.missing.getFirst().add(0L);
          image.sums.getFirst()
                    .add(row == 1
                        ? base.add(span)
                        : base);
        }
        final byte[] stored = image.encode();
        assertEquals(base, point(parts, 10, stored).sum(0));
        assertEquals(base.add(span), point(parts, 11, stored).sum(0), "width " + width + " from " + base);
        assertEquals(base, point(parts, 200, stored).sum(0));
      }
    }
  }

  @Test
  @Verifies("FMT-604")
  void aValueOutsideTheRangeOfAColumnWidensIt() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    for (int width = 1; width <= 64; width++) {
      final long top = Long.MIN_VALUE + (width == 64
          ? -1L
          : (1L << width) - 1);
      final List<Change> changes =
          List.of(new Change(0, 256, List.of(Long.MIN_VALUE), 1), new Change(0, 256, List.of(top), 1));
      final TemporalAggregateParts.Builder builder = parts.builder();
      changes.forEach(change -> builder.add(0, 256, new long[] {change.values().getFirst()}, 1, 1));
      final byte[] stored = builder.encode(true);
      assertAnswer(parts, new byte[][] {stored}, changes, List.of(ALL), 77);
      assertArrayEquals(TemporalAggregatePartImage.of(8, List.of(ALL), changes, true).encode(), stored);
    }
  }

  /** Sums have 128 bits: a few of the largest values already need columns of 64, 65 and more bits. */
  @Test
  @Verifies("FMT-601")
  void sumsBeyond64BitsAreStoredInFull() {
    final TemporalAggregateParts parts = parts(8, List.of(SUM));
    for (final long value : new long[] {Long.MAX_VALUE, Long.MIN_VALUE}) {
      for (int count = 1; count <= 9; count++) {
        final List<Change> changes = new ArrayList<>(List.of(new Change(0, 30, List.of(1L), 1)));
        final TemporalAggregateParts.Builder builder = parts.builder();
        builder.add(0, 30, new long[] {1}, 1, 1);
        for (int at = 0; at < count; at++) {
          changes.add(new Change(10, 20, List.of(value), 1));
          builder.add(10, 20, new long[] {value}, 1, 1);
        }
        final byte[] stored = builder.encode(true);
        assertArrayEquals(TemporalAggregatePartImage.of(8, List.of(SUM), changes, true).encode(), stored);
        for (final long point : new long[] {0, 9, 10, 19, 20, 29, 30}) {
          assertAnswer(parts, new byte[][] {stored}, changes, List.of(SUM), point);
        }
      }
    }
  }

  @Test
  @Verifies("FMT-604")
  void countsBeyond64BitsFailInsteadOfWrapping() {
    final TemporalAggregateParts parts = parts(8, List.of(SUM));
    final TemporalAggregatePartImage image = new TemporalAggregatePartImage(8, List.of(SUM));
    image.endpoints.add(0L);
    image.counts.add(Long.MAX_VALUE);
    image.missing.getFirst().add(0L);
    image.sums.getFirst().add(BigInteger.ZERO);
    final byte[] stored = image.encode();
    assertEquals(Long.MAX_VALUE, point(parts, 0, stored).count());
    assertThrows(ArithmeticException.class, () -> point(parts, 0, stored, stored));
    final TemporalAggregateParts.Builder folded = parts.builder();
    folded.merge(store(stored, stored), 1);
    final var storeValue = store(stored, stored);
    assertThrows(ArithmeticException.class, () -> folded.merge(storeValue, 2));
  }

  @Test
  @Verifies("FMT-604")
  void chunkCountsAndOverlapFollowTheRule() {
    for (final int[] expected : new int[][] {{1, 1}, {8, 1}, {2048, 1}, {2049, 2}, {4088, 2}, {4089, 3}, {6128, 3}}) {
      final byte[] part = new byte[expected[0]];
      for (int at = 0; at < part.length; at++) {
        part[at] = (byte) (at * 31 + (at >>> 8));
      }
      assertEquals(expected[1], TemporalAggregateParts.chunkCount(part.length));
      for (int chunk = 0; chunk < expected[1]; chunk++) {
        assertArrayEquals(Arrays.copyOfRange(part, chunk * 2040, Math.min(part.length, chunk * 2040 + 2048)),
            TemporalAggregateParts.chunk(part, chunk));
      }
    }
  }

  /**
   * A header one byte longer or shorter moves every packed field by eight bits, and a wider column by
   * fewer, so over this range of sizes fields start at every bit around the chunk boundaries.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 9, 17, 33, 63, 64, 65, 121})
  @Verifies("FMT-604")
  void fieldsAroundChunkBoundariesReadOneChunkEach(final int minimumWidth) {
    final List<Lane> lanes = List.of(ALL);
    final TemporalAggregateParts parts = parts(14, lanes);
    for (int rows = 180; rows < 240; rows += 7) {
      final List<Change> changes = new ArrayList<>();
      for (int row = 0; row < rows; row++) {
        changes.add(new Change(row * 3L + 1, 16_000 - row, List.of(row * 0x0123_4567_89ABL), 1));
      }
      final TemporalAggregatePartImage image = TemporalAggregatePartImage.of(14, lanes, changes, true);
      image.minimumWidth = minimumWidth;
      final byte[] stored = image.encode();
      for (int point = 0; point < 16_384; point += 97) {
        assertAnswer(parts, new byte[][] {stored}, changes, lanes, point);
      }
      final TemporalAggregateParts.Builder folded = parts.builder();
      folded.merge(store(stored), 1);
      image.minimumWidth = 0;
      assertArrayEquals(image.encode(), folded.encode(true));
    }
  }

  /**
   * The endpoints of a part may end before, at and behind the start of a chunk. The answer counts
   * every endpoint at or before the point, so it changes exactly at an endpoint, also at the first of
   * a chunk.
   */
  @Test
  @Verifies("FMT-604")
  @Verifies("FMT-605")
  void anEndpointCountsFromItsOwnCoordinateOnInEveryChunk() {
    final List<Lane> lanes = List.of(new Lane(false, false));
    final TemporalAggregateParts parts = parts(14, lanes);
    final Set<Integer> chunks = new HashSet<>();
    for (int rows = 1_150; rows < 1_180; rows++) {
      assertCountsAtEveryEndpoint(parts, lanes, rows, chunks);
    }
    for (int rows = 2_315; rows < 2_345; rows++) {
      assertCountsAtEveryEndpoint(parts, lanes, rows, chunks);
    }
    assertTrue(chunks.containsAll(Set.of(1, 2, 3)), "Tables on both sides of a chunk's start: " + chunks);
  }

  private static void assertCountsAtEveryEndpoint(final TemporalAggregateParts parts, final List<Lane> lanes,
      final int rows, final Set<Integer> chunks) {
    final List<Change> changes = new ArrayList<>(rows);
    for (int row = 0; row < rows; row++) {
      changes.add(new Change(row * 5L + 3, 16_383, Collections.singletonList(1L), 1));
    }
    final byte[] stored = TemporalAggregatePartImage.of(14, lanes, changes, true).encode();
    // Behind the rows of the endpoints lie their totals; the table alone decides how far a search goes.
    chunks.add(Math.ceilDiv((rows + 1) * 14, 2_040 * Byte.SIZE));
    final TemporalAggregateParts.PointReader reader = parts.reader(store(stored));
    for (int row = 0; row < rows; row++) {
      assertEquals(row, reader.point(new long[] {1}, row * 5L + 2).count());
      assertEquals(row + 1, reader.point(new long[] {1}, row * 5L + 3).count());
    }
    assertEquals(rows, reader.point(new long[] {1}, 16_382).count());
    assertEquals(0, reader.point(new long[] {1}, 16_383).count());
  }

  /**
   * The last endpoint of a part starts with the first bit that belongs to the second chunk alone. It
   * is whole in the first chunk, too, and no other endpoint follows it there.
   */
  @Test
  @Verifies("FMT-604")
  @Verifies("FMT-605")
  void aLastEndpointThatStartsWithAChunkEndsTheTable() {
    final List<Lane> lanes = List.of(new Lane(false, false));
    final int stride = 2_040 * Byte.SIZE;
    int found = 0;
    for (int width = 12; width <= 16; width++) {
      final TemporalAggregateParts parts = parts(width, lanes);
      final long end = (1L << width) - 1;
      for (int first = 0; first < 2; first++) {
        // The bytes before the endpoints do not depend on their exact number.
        final int before = new Fixed(ending(width, lanes, 1_000, first, end), 3 + 4, 4).behind(3) * Byte.SIZE;
        if ((stride - before) % width != 0) {
          continue;
        }
        final int rows = (stride - before) / width;
        final byte[] stored = ending(width, lanes, rows, first, end);
        assertEquals(width, stored[4], "the width of a coordinate");
        assertEquals(before, new Fixed(stored, 3 + 4, 4).behind(3) * Byte.SIZE);
        found++;
        final TemporalAggregateParts.PointReader reader = parts.reader(store(stored));
        for (int row = 0; row < rows; row++) {
          assertEquals(row + 1, reader.point(new long[] {1}, row * 2L + first).count(), "width " + width);
        }
        assertEquals(rows, reader.point(new long[] {1}, end - 1).count());
        assertEquals(0, reader.point(new long[] {1}, end).count());
      }
    }
    assertTrue(found > 0, "no table ends with the start of a chunk");
  }

  /** Records that start at every second coordinate and end together. */
  private static byte[] ending(final int height, final List<Lane> lanes, final int rows, final int first,
      final long end) {
    final List<Change> changes = new ArrayList<>(rows);
    for (int row = 0; row < rows; row++) {
      changes.add(new Change(row * 2L + first, end, Collections.singletonList(1L), 1));
    }
    return TemporalAggregatePartImage.of(height, lanes, changes, true).encode();
  }

  /**
   * The last chunk of a part is not repeated by a next one, so fields may start in its last eight
   * bytes: every part of up to 2,048 bytes, and every longer one, is read up to its last bit.
   */
  @Test
  @Verifies("FMT-604")
  void fieldsInTheLastBytesOfThePartReadBack() {
    final List<Lane> lanes = List.of(EXTREMA);
    final TemporalAggregateParts parts = parts(14, lanes);
    final Set<Integer> chunks = new HashSet<>();
    for (int rows = 20; rows < 260; rows++) {
      final List<Change> changes = new ArrayList<>();
      for (int row = 0; row < rows; row++) {
        changes.add(new Change(row * 32L, row * 32L + 32, List.of(row * 0x0123_4567_89ABL), 1));
      }
      final TemporalAggregatePartImage image = TemporalAggregatePartImage.of(14, lanes, changes, true);
      for (int width = 0; width < 12; width++) {
        image.minimumWidth = width;
        final byte[] stored = image.encode();
        final int count = TemporalAggregateParts.chunkCount(stored.length);
        if (stored.length <= 2040 * count) {
          continue;
        }
        chunks.add(count);
        for (long point = 0; point < rows * 32L + 32; point += 32) {
          assertAnswer(parts, new byte[][] {stored}, changes, lanes, point);
        }
      }
    }
    assertTrue(chunks.contains(1) && chunks.size() > 1, "One part of one chunk and longer ones: " + chunks);
  }

  /** Rows lie in one place, so a fold looks up a chunk per row and per vector and not per field. */
  @Test
  @Verifies("FMT-605")
  void aFoldLooksUpAChunkOncePerRowAndVector() {
    final TemporalAggregateParts parts = parts(14, List.of(ALL));
    final List<Change> changes = new ArrayList<>();
    for (int row = 0; row < 600; row++) {
      changes.add(new Change(row * 3L, 16_000 - row, List.of(row * 0x0123_4567_89ABL), 1));
    }
    final TemporalAggregatePartImage image = TemporalAggregatePartImage.of(14, List.of(ALL), changes, true);
    final byte[] stored = image.encode();
    final int chunks = TemporalAggregateParts.chunkCount(stored.length);
    assertTrue(chunks > 8, "The tables must lie in different chunks");
    final TemporalAggregateParts.Builder folded = parts.builder();
    folded.merge(store(stored), 1);
    final long limit = 2L * image.endpoints.size() + 2L * image.nodes.size() + 2L * chunks;
    assertTrue(folded.chunkTurns() > 0 && folded.chunkTurns() <= limit, folded.chunkTurns() + " of " + limit);
  }

  @Test
  @Verifies("FMT-604")
  void aPartLongerThanTheLargestArrayIsRefused() {
    // One node without values, 34 bits for its vector start, and the largest vector table that fits:
    // 27 bytes before the packed region, 36 bits of node row, then the table up to byte 2^31 - 1.
    final long table = (long) Integer.MAX_VALUE * 8 - 27 * 8 - 36;
    assertEquals(27, counted(0, 1, table).length);
    assertEquals(0, point(parts(8, List.of(ALL)), 15, firstChunk(counted(0, 1, table))).count());
    refused(firstChunk(counted(0, 1, table + 1)));
  }

  /**
   * The start of a vector has as many bits as the size of the vector table needs, its size as many as
   * its octet says. In a table of 2^33 bits with sizes of 31 bits the two have 65 bits, more than one
   * load gives: they are read one after the other, and the size in full. One record, one node, one
   * vector of 2^30 + 1 entries of one bit: the first is 0, the last is 1, and the last bit of the
   * size is its highest. The part has a gigabyte, of which the store makes the chunks that are read.
   * The same node with a table of eight bits reads start and size with one load.
   */
  @Test
  @Verifies("FMT-601")
  @Verifies("FMT-605")
  void theStartAndTheSizeOfAVectorAreReadWhereTheyDoNotFitOneWord() {
    final TemporalAggregateParts parts = parts(8, List.of(EXTREMA));
    // No bits for coordinates, counts and missing values: one endpoint at 0 with one record. A node row
    // has two links of one bit, then the start and the size of its vector.
    final byte[] head = hex(HexFormat.of()
                                     .formatHex(TemporalAggregatePartImage.header(1, 8, 1,
                                         List.of(0, 0, 0, 0, 0, 31, 1, 0), numbers(1, 1, 1L << 33, 0, 2, 0, 1, 0, 0)))
        // Links in bits 0 and 1, the start 0 in bits 2 to 35, the size in bits 36 to 66, the table from bit
        // 67.
        + "00000000" + "10000000" + "04");
    final long table = (head.length - 9) * 8L + 67;
    final long last = table + (1L << 30);
    final int length = Math.toIntExact(head.length - 9 + (67 + (1L << 33) + 7) / 8);
    final TemporalAggregateParts.Store sparse = (part, chunk) -> {
      if (chunk >= TemporalAggregateParts.chunkCount(length)) {
        return null;
      }
      final long from = chunk * 2040L;
      final byte[] bytes = new byte[(int) Math.min(TemporalAggregateParts.CHUNK_BYTES, length - from)];
      if (from < head.length) {
        System.arraycopy(head, (int) from, bytes, 0, Math.min(bytes.length, head.length - (int) from));
      }
      final long at = (last >>> 3) - from;
      if (at >= 0 && at < bytes.length) {
        bytes[(int) at] |= (byte) (1 << (last & 7));
      }
      return bytes;
    };
    final AggregateSummary answer = parts.point(sparse, new long[] {1}, 15);
    assertEquals(1, answer.count());
    assertEquals(1, answer.present(0));
    assertEquals(0, answer.min(0), "the first entry of the vector");
    assertEquals(1, answer.max(0), "the last of its 2^30 + 1 entries");
    // The start has 4 bits here: links, start in bits 2 to 5, size 1 in bits 6 to 36, a value of eight
    // bits from bit 37.
    final byte[] narrow = TemporalAggregatePartImage.header(1, 8, 1, List.of(0, 0, 0, 0, 0, 31, 8, 0),
        numbers(1, 1, 8, 0, 2, 0, 1, 0, 0));
    final AggregateSummary small = point(parts, 15, hex(HexFormat.of().formatHex(narrow) + "40000000" + "400b"));
    assertEquals(90, small.min(0));
    assertEquals(90, small.max(0));
  }

  private static byte[] firstChunk(final byte[] start) {
    return Arrays.copyOf(start, 2048);
  }

  /** The nine octets of a tree part of one lane with a sum and extrema, all 0, but one. */
  private static List<Integer> octets(final int at, final int value) {
    final List<Integer> octets = new ArrayList<>(Collections.nCopies(9, 0));
    octets.set(at, value);
    return octets;
  }

  /** Numbers as they are stored: unsigned, so -1 is the largest of eight bytes. */
  private static List<BigInteger> numbers(final long... numbers) {
    return Arrays.stream(numbers).mapToObj(number -> new BigInteger(Long.toUnsignedString(number))).toList();
  }

  /**
   * The bytes before the packed region of a tree part of one lane with a sum and extrema whose
   * columns all have no width, so that only its numbers count. Every endpoint is the coordinate 0
   * with one record, which has no value; every node is the root.
   */
  private static byte[] counted(final long endpoints, final long nodes, final long vectorBits) {
    // The bases of record counts and missing values are 1, stored as 2; the identity of the root is 1.
    return TemporalAggregatePartImage.header(1, 8, 1, octets(0, 0),
        numbers(endpoints, nodes, vectorBits, 0, 2, 2, 0, 0, nodes == 0
            ? 0
            : 1, 0, 0));
  }

  /** A part that starts with these bytes and has a packed region of so many bits, all of them 0. */
  private static byte[] zeros(final byte[] start, final long bits) {
    return Arrays.copyOf(start, Math.toIntExact(Math.min(2048, start.length + (bits + 7) / 8)));
  }

  /** The smallest and the largest stored number of every length from 0 to 8 bytes. */
  private static List<Long> storedNumbers() {
    final List<Long> numbers = new ArrayList<>(List.of(0L));
    for (int length = 1; length <= 8; length++) {
      final long smallest = 1L << 8 * (length - 1);
      final long largest = length == 8
          ? -1L
          : (1L << 8 * length) - 1;
      // A signed number is stored as twice its value or as one less than twice its negation, so the
      // two smallest and the two largest stored numbers of a length are one of each sign.
      numbers.addAll(List.of(smallest, smallest + 1, largest - 1, largest));
    }
    return numbers;
  }

  /** The signed number that is stored as this unsigned one. */
  private static long signed(final long stored) {
    return stored >>> 1 ^ -(stored & 1);
  }

  /**
   * One tree part of one lane with a sum and extrema, in a domain of 2^62 coordinates: one endpoint,
   * one node and one vector entry. Every column has one row, so every base is the value itself, and
   * every number of the part can be chosen.
   */
  private record Single(long coordinate, long count, long missing, BigInteger sum, long node, long value,
      long frequency) {
    private static final int HEIGHT = 62;

    /** One record with the value 0 at the last coordinate of the domain's first half and after. */
    private static Single plain() {
      return new Single(0, 1, 0, BigInteger.ZERO, 1L << HEIGHT, 0, 1);
    }

    private TemporalAggregatePartImage image() {
      final TemporalAggregatePartImage image = new TemporalAggregatePartImage(HEIGHT, List.of(ALL));
      image.endpoints.add(coordinate);
      image.counts.add(count);
      image.missing.getFirst().add(missing);
      image.sums.getFirst().add(sum);
      image.nodes.add(new Node(node, -1, -1, List.of(List.of(new Entry(value, frequency)))));
      return image;
    }

    /** The first coordinate of the node. */
    private long point() {
      final int depth = Long.SIZE - 1 - Long.numberOfLeadingZeros(node);
      return node - (1L << depth) << HEIGHT - depth;
    }

    /**
     * Whether a point read alone can answer: totals and frequencies of live records are not negative.
     */
    private boolean live() {
      return count >= 0 && missing >= 0 && missing <= count && frequency > 0 && coordinate <= point();
    }
  }

  /**
   * Every number of a tree part at every length: the part reads back, and a fold of it writes the
   * same bytes, so reader and writer agree with the plain model at both ends of every length.
   */
  @Test
  @Verifies("FMT-601")
  void everyNumberOfATreePartReadsBackAtEveryLength() {
    final List<Single> parts = new ArrayList<>();
    final Single plain = Single.plain();
    final long last = (1L << Single.HEIGHT) - 1;
    for (final long stored : storedNumbers()) {
      final long number = signed(stored);
      // The base of the coordinates: an odd coordinate is not shifted, so it is its own base.
      if (stored >= 0 && stored <= last && (stored == 0 || stored % 2 == 1)) {
        parts.add(new Single(stored, 1, 0, BigInteger.ZERO, (1L << Single.HEIGHT) + stored, 0, 1));
      }
      // A sum that is not 0 keeps the endpoint also where the record count is 0.
      parts.add(new Single(0, number, 0, BigInteger.ONE, plain.node(), 0, 1));
      // The present values, the record count less the missing ones, are a number of 64 bits too.
      final long count = number == Long.MAX_VALUE
          ? number
          : number < 0
              ? Math.min(1, Long.MAX_VALUE + number)
              : number + 1;
      parts.add(new Single(0, count, number, BigInteger.ONE, plain.node(), 0, 1));
      // The low word of the smallest sum, with the high word its sign gives, and the high word alone.
      parts.add(new Single(0, 1, 0, BigInteger.valueOf(number), plain.node(), 0, 1));
      parts.add(new Single(0, 1, 0, BigInteger.valueOf(number).shiftLeft(64), plain.node(), 0, 1));
      // Identities are 1 to 2^63 - 1.
      if (stored > 0) {
        parts.add(new Single(0, 1, 0, BigInteger.ZERO, stored, 0, 1));
      }
      parts.add(new Single(0, 1, 0, BigInteger.ZERO, plain.node(), number, 1));
      // An entry of the frequency f has the excess count f - 1, and no entry has the frequency 0.
      if (number != -1 && number != Long.MAX_VALUE) {
        parts.add(new Single(0, 1, 0, BigInteger.ZERO, plain.node(), 0, number + 1));
      }
    }
    // The largest coordinate and the largest identity, which are below the largest number of eight
    // bytes.
    parts.add(new Single(last, 1, 0, BigInteger.ZERO, (1L << Single.HEIGHT) + last, 0, 1));
    parts.add(new Single(0, 1, 0, BigInteger.ZERO, Long.MAX_VALUE, 0, 1));
    assertTrue(parts.size() > 240, "Parts: " + parts.size());
    final TemporalAggregateParts reader = parts(Single.HEIGHT, List.of(ALL));
    int answered = 0;
    for (final Single part : parts) {
      final byte[] stored = part.image().encode();
      final TemporalAggregateParts.Builder folded = reader.builder();
      folded.merge(store(stored), 1);
      assertEquals(HexFormat.of().formatHex(stored), HexFormat.of().formatHex(folded.encode(false)), part.toString());
      if (part.live()) {
        answered++;
        final AggregateSummary answer = point(reader, part.point(), stored);
        final long present = part.count() - part.missing();
        assertEquals(part.count(), answer.count(), part.toString());
        assertEquals(present, answer.present(0), part.toString());
        assertEquals(part.sum(), answer.sum(0), part.toString());
        assertEquals(present == 0
            ? Long.MAX_VALUE
            : part.value(), answer.min(0), part.toString());
        assertEquals(present == 0
            ? Long.MIN_VALUE
            : part.value(), answer.max(0), part.toString());
      }
    }
    assertTrue(answered > parts.size() / 2, "Answered: " + answered);
  }

  /**
   * The base of the candidate values at every length, in a candidate part of one lane with extrema.
   */
  @Test
  @Verifies("FMT-601")
  void theBaseOfCandidateValuesReadsBackAtEveryLength() {
    final TemporalAggregateParts parts = parts(8, List.of(EXTREMA));
    for (final long stored : storedNumbers()) {
      final long value = signed(stored);
      final TemporalAggregateParts.Builder builder = parts.builder();
      builder.add(10, 20, new long[] {value}, 1, 1);
      final List<Change> changes = List.of(new Change(10, 20, List.of(value), 1));
      final byte[] part = builder.encode(false);
      assertEquals(
          HexFormat.of().formatHex(TemporalAggregatePartImage.of(8, List.of(EXTREMA), changes, false).encode()),
          HexFormat.of().formatHex(part));
      assertEquals(2, part[0]);
      assertAnswer(parts, new byte[][] {part}, changes, List.of(EXTREMA), 15);
    }
  }

  /**
   * The counts of a tree part at both ends of every length that a part can have. A part of many rows
   * without width is a few bytes, and of a longer one a point read needs the first chunk only.
   */
  @Test
  @Verifies("FMT-601")
  @Verifies("FMT-604")
  void theCountsOfATreePartReadBackAtEveryLength() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    for (final long endpoints : new long[] {0, 1, 255, 256, 65_535, 65_536, (1 << 24) - 1, 1 << 24,
        Integer.MAX_VALUE}) {
      assertEquals(endpoints == 0
          ? 0
          : 1, point(parts, 15, counted(endpoints, 0, 0)).count());
      // A byte more than the tables need is refused.
      refused(zeros(counted(endpoints, 0, 0), 8));
    }
    // 2^28 nodes of 58 bits fit into 2^31 - 1 bytes; 2^29 nodes of 60 bits do not.
    for (final long nodes : new long[] {1, 255, 256, 65_535, 65_536, (1 << 24) - 1, 1 << 24, 1 << 28}) {
      final long bits = nodes * 2 * TemporalAggregatePartImage.bits(nodes);
      assertEquals(1, point(parts, 15, zeros(counted(1, nodes, 0), bits)).count());
      if (bits < 2_000 * 8) {
        refused(zeros(counted(1, nodes, 0), bits + 8));
      }
    }
    refused(zeros(counted(1, 1 << 29, 0), (1L << 29) * 60));
    // The largest table of vectors ends with the last of 2^31 - 1 bytes, behind 28 bytes and a node.
    final long largest = (long) Integer.MAX_VALUE * 8 - 28 * 8 - 36;
    assertEquals(28, counted(1, 1, largest).length);
    for (final long vectorBits : new long[] {1, 255, 256, 65_535, 65_536, (1 << 24) - 1, 1 << 24, (1L << 32) - 1,
        1L << 32, largest}) {
      final long bits = 2 + TemporalAggregatePartImage.bits(vectorBits) + vectorBits;
      assertEquals(1, point(parts, 15, zeros(counted(1, 1, vectorBits), bits)).count());
      if (bits < 2_000 * 8) {
        refused(zeros(counted(1, 1, vectorBits), bits + 8));
      }
    }
    refused(zeros(counted(1, 1, largest + 1), largest));
  }

  /**
   * The start and the size of a vector take 34 and up to 31 bits in a part with a table of 2^33 bits,
   * the smallest one that needs so many. The last value of the table, 2^30 bytes behind the node, is
   * 7 and all others are 0. A vector of one value starts with it, and one of 2^30 values ends with
   * it.
   */
  @Test
  @Verifies("FMT-601")
  @Verifies("FMT-605")
  void aVectorAtTheEndOfAVeryLongTableIsFound() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL, ALL));
    final long table = 1L << 33;
    for (final int[] vector : new int[][] {{29, 1}, {30, 1}, {31, 1}, {31, 1 << 30}}) {
      final int sizeWidth = vector[0];
      final int size = vector[1];
      final byte[] header =
          TemporalAggregatePartImage.header(1, 8, 2, List.of(0, 0, 0, 0, 0, 0, 0, 0, sizeWidth, 8, 0, sizeWidth, 8, 0),
              numbers(1, 1, table, 0, 2, 0, 0, 0, 2, 0, 0, 1, 0, 0, 0, 0));
      // Two links of one bit, then the start and the size of the first lane; the second has no vector.
      final BigInteger node = BigInteger.valueOf(table - 8L * size)
                                        .or(BigInteger.valueOf(size).shiftLeft(34))
                                        .shiftLeft(2 + header.length * 8);
      final long nodeBits = 2 + 2L * (34 + sizeWidth);
      final BigInteger value = BigInteger.valueOf(7);
      final long valueAt = header.length * 8L + nodeBits + table - 8;
      final int length = Math.toIntExact(Math.ceilDiv(header.length * 8L + nodeBits + table, 8));
      final TemporalAggregateParts.Store store = (part, chunk) -> {
        final long from = chunk * 2_040L;
        final byte[] bytes = new byte[(int) Math.min(2_048, length - from)];
        if (chunk == 0) {
          System.arraycopy(header, 0, bytes, 0, header.length);
          put(bytes, node, 0);
        }
        put(bytes, value, valueAt - from * 8);
        return bytes;
      };
      final AggregateSummary answer = parts.point(store, new long[] {1}, 15);
      assertEquals(1, answer.count());
      assertEquals(1, answer.present(0));
      assertEquals(size == 1
          ? 7
          : 0, answer.min(0), "size of " + sizeWidth + " bits");
      assertEquals(7, answer.max(0));
      assertEquals(0, answer.present(1));
    }
  }

  /** Sets the bits of a number that lie inside the bytes, the lowest at a bit from their start on. */
  private static void put(final byte[] bytes, final BigInteger number, final long at) {
    for (int bit = 0; bit < number.bitLength(); bit++) {
      final long place = at + bit;
      if (number.testBit(bit) && place >= 0 && place < bytes.length * 8L) {
        bytes[(int) (place / 8)] |= (byte) (1 << place % 8);
      }
    }
  }

  /**
   * Every count of lanes with every count of sums, with extrema in no lane, in the first and in all
   * of them: the numbers of a part, and those before its extrema, then end before, with and behind
   * each word of sixteen lengths.
   */
  @Test
  @Verifies("FMT-601")
  void everyMixOfLanesHasTheBytesAndAnswersOfThePlainModel() {
    for (int count = 1; count <= 16; count++) {
      for (int summed = 0; summed <= count; summed++) {
        for (final int extrema : new int[] {0, 1, count}) {
          final List<Lane> lanes = new ArrayList<>();
          for (int lane = 0; lane < count; lane++) {
            lanes.add(new Lane(lane < summed, lane < extrema));
          }
          assertPartsOfThePlainModel(lanes);
        }
      }
    }
  }

  private static void assertPartsOfThePlainModel(final List<Lane> lanes) {
    final TemporalAggregateParts parts = parts(20, lanes);
    final List<Change> changes = new ArrayList<>();
    for (int row = 0; row < 3; row++) {
      final List<Long> values = new ArrayList<>();
      for (int lane = 0; lane < lanes.size(); lane++) {
        // Numbers of one to eight bytes, so that a length differs from its neighbours.
        values.add((row + lane) % 5 == 4
            ? null
            : (long) (row - 9) << 7 * (lane % 8));
      }
      changes.add(new Change(1_000 + row * 300_000L, 1_000_000 - row * 7L, values, 1));
    }
    for (final boolean checkpoint : new boolean[] {true, false}) {
      final byte[] part = TemporalAggregatePartImage.of(20, lanes, changes, checkpoint).encode();
      for (final long point : new long[] {999, 1_000, 301_000, 601_000, 999_985, 999_986, 999_999, 1_000_000}) {
        assertAnswer(parts, new byte[][] {part}, changes, lanes, point);
      }
      final TemporalAggregateParts.Builder folded = parts.builder();
      folded.merge(store(part), 1);
      assertEquals(HexFormat.of().formatHex(TemporalAggregatePartImage.of(20, lanes, changes, true).encode()),
          HexFormat.of().formatHex(folded.encode(true)));
    }
  }

  /** Sixteen lanes of every kind: the bytes before the numbers take several words of eight bytes. */
  @Test
  @Verifies("FMT-601")
  void partsOfSixteenLanesHaveTheBytesAndAnswersOfThePlainModel() {
    final List<Lane> lanes = new ArrayList<>();
    for (int lane = 0; lane < 16; lane++) {
      lanes.add(new Lane(lane % 2 == 0, lane % 4 < 2 || lane > 12));
    }
    final TemporalAggregateParts parts = parts(20, lanes);
    final List<Change> changes = new ArrayList<>();
    for (int row = 0; row < 30; row++) {
      final List<Long> values = new ArrayList<>();
      for (int lane = 0; lane < 16; lane++) {
        values.add((row + lane) % 5 == 0
            ? null
            : (long) (row - 9) << 4 * lane);
      }
      changes.add(new Change(row * 1_000L + row % 3, 1_000_000 - row * 7L, values, 1));
    }
    for (final boolean checkpoint : new boolean[] {true, false}) {
      final TemporalAggregateParts.Builder builder = parts.builder();
      for (final Change change : changes) {
        final long[] values = new long[16];
        long present = 0;
        for (int lane = 0; lane < 16; lane++) {
          if (change.values().get(lane) != null) {
            values[lane] = change.values().get(lane);
            present |= 1L << lane;
          }
        }
        builder.add(change.from(), change.to(), values, present, 1);
      }
      final byte[] part = builder.encode(checkpoint);
      assertEquals(checkpoint
          ? 1
          : 2, part[0]);
      assertEquals(HexFormat.of().formatHex(TemporalAggregatePartImage.of(20, lanes, changes, checkpoint).encode()),
          HexFormat.of().formatHex(part));
      for (long point = 0; point < 1L << 20; point += 4_999) {
        assertAnswer(parts, new byte[][] {part}, changes, lanes, point);
      }
      final TemporalAggregateParts.Builder folded = parts.builder();
      folded.merge(store(part), 1);
      assertEquals(HexFormat.of().formatHex(TemporalAggregatePartImage.of(20, lanes, changes, true).encode()),
          HexFormat.of().formatHex(folded.encode(true)));
    }
  }

  /**
   * A read of totals answers for the lanes it was asked what a read of every lane answers, in parts
   * of 16 lanes, the most a declaration has, and of 9, without extrema: the lengths of their later
   * numbers lie behind the first word of lengths. The store copies its first chunk or lends it.
   */
  @Test
  @Verifies("FMT-605")
  void totalsOfSomeOfManyLanesAreThoseOfTheWholeAnswer() {
    for (final int[] shape : new int[][] {{16, 8}, {9, 20}}) {
      final int count = shape[0];
      final List<Lane> lanes = new ArrayList<>();
      for (int lane = 0; lane < count; lane++) {
        lanes.add(new Lane(lane % 3 != 2, false));
      }
      final TemporalAggregateParts parts = parts(20, lanes);
      final TemporalAggregateParts.Builder builder = parts.builder();
      final List<Change> changes = new ArrayList<>();
      for (int row = 0; row < shape[1]; row++) {
        final long[] values = new long[count];
        final List<Long> given = new ArrayList<>();
        long present = 0;
        for (int lane = 0; lane < count; lane++) {
          if ((row + lane) % 5 != 0) {
            values[lane] = (long) (row - 3) << 3 * (lane % 16);
            present |= 1L << lane;
          }
          given.add((row + lane) % 5 != 0
              ? values[lane]
              : null);
        }
        builder.add(row * 1_000L + row % 3, 1_000_000 - row * 7L, values, present, 1);
        changes.add(new Change(row * 1_000L + row % 3, 1_000_000 - row * 7L, given, 1));
      }
      final byte[] part = builder.encode(true);
      assertTrue(part.length < TemporalAggregateParts.CHUNK_BYTES, part.length + " bytes: one chunk, which is lent");
      final long[] ids = {1};
      final long all = (1L << count) - 1;
      for (final long point : new long[] {0, 999, 1_000, 2_002, 7_001, 500_000, 999_951, 999_986, 1_000_000}) {
        final AggregateSummary whole = parts.point(store(part), ids, point);
        assertTotals(whole, changes, lanes, point);
        for (int lane = -1; lane < count; lane++) {
          final long one = lane < 0
              ? 0
              : 1L << lane;
          for (final long[] asked : new long[][] {{one, 0}, {0, one}, {one, one}, {all & ~one, one},
              {one, all & ~one}}) {
            final Lending lender = lending(part);
            final AggregateSummary lent = parts.point(lender, ids, point, null, asked[0], asked[1], 0);
            assertEquals(1, lender.lent(), "a read of totals borrows the first chunk");
            final AggregateSummary copied = parts.point(store(part), ids, point, null, asked[0], asked[1], 0);
            for (final AggregateSummary answer : List.of(lent, copied)) {
              final String where =
                  count + " lanes, point " + point + ", lane " + lane + " of " + Arrays.toString(asked);
              assertEquals(whole.count(), answer.count(), where);
              for (int each = 0; each < count; each++) {
                final boolean sum = (asked[1] >> each & 1) != 0;
                assertEquals((asked[0] >> each & 1) != 0 || sum
                    ? whole.present(each)
                    : 0, answer.present(each), where + " present " + each);
                assertEquals(sum
                    ? whole.sum(each)
                    : BigInteger.ZERO, answer.sum(each), where + " sum " + each);
              }
            }
          }
        }
      }
    }
  }

  /**
   * The numbers of the vectors start behind the totals of the lanes. Here they start at the
   * seventeenth number of the part, the first whose length lies behind the first word of lengths: in
   * a tree and in a part of candidates.
   */
  @Test
  @Verifies("FMT-601")
  void theNumbersOfTheVectorsStartBehindTheFirstWordOfLengths() {
    for (final List<Lane> lanes : List.of(List.of(ALL, ALL, ALL, EXTREMA, EXTREMA),
        List.of(ALL, ALL, ALL, ALL, EXTREMA))) {
      final TemporalAggregateParts parts = parts(12, lanes);
      final List<Change> changes = new ArrayList<>();
      for (int row = 0; row < 6; row++) {
        final List<Long> values = new ArrayList<>();
        for (int lane = 0; lane < 5; lane++) {
          values.add((row + lane) % 4 == 0
              ? null
              : (row - 2L) * (1_000 + lane) + 70_000);
        }
        changes.add(new Change(row * 100L + 5, 4_000 - row * 9L, values, 1));
      }
      for (final boolean checkpoint : new boolean[] {true, false}) {
        final TemporalAggregateParts.Builder builder = parts.builder();
        for (final Change change : changes) {
          final long[] values = new long[5];
          long present = 0;
          for (int lane = 0; lane < 5; lane++) {
            if (change.values().get(lane) != null) {
              values[lane] = change.values().get(lane);
              present |= 1L << lane;
            }
          }
          builder.add(change.from(), change.to(), values, present, 1);
        }
        final byte[] part = builder.encode(checkpoint);
        assertEquals(HexFormat.of().formatHex(TemporalAggregatePartImage.of(12, lanes, changes, checkpoint).encode()),
            HexFormat.of().formatHex(part));
        for (long point = 0; point < 1L << 12; point += 13) {
          assertAnswer(parts, new byte[][] {part}, changes, lanes, point);
        }
      }
    }
  }

  /**
   * A part of exactly 32 numbers fills two words of lengths, and none of its half bytes is without a
   * number: fifteen lanes without extrema, seven of them with a sum.
   */
  @Test
  @Verifies("FMT-601")
  void aPartOfThirtyTwoNumbersHasALengthInEveryHalfByte() {
    final List<Lane> lanes = new ArrayList<>();
    for (int lane = 0; lane < 15; lane++) {
      lanes.add(new Lane(lane % 2 == 1, false));
    }
    final TemporalAggregateParts parts = parts(12, lanes);
    final List<Change> changes = new ArrayList<>();
    for (int row = 0; row < 9; row++) {
      final List<Long> values = new ArrayList<>();
      for (int lane = 0; lane < 15; lane++) {
        values.add((row + lane) % 4 == 0
            ? null
            : (row - 4L) * (300 + lane) << 2 * lane);
      }
      changes.add(new Change(row * 50L + 3, 3_000 - row * 11L, values, 1));
    }
    for (final boolean checkpoint : new boolean[] {true, false}) {
      final TemporalAggregateParts.Builder builder = parts.builder();
      for (final Change change : changes) {
        final long[] values = new long[15];
        long present = 0;
        for (int lane = 0; lane < 15; lane++) {
          if (change.values().get(lane) != null) {
            values[lane] = change.values().get(lane);
            present |= 1L << lane;
          }
        }
        builder.add(change.from(), change.to(), values, present, 1);
      }
      final byte[] part = builder.encode(checkpoint);
      assertEquals(HexFormat.of().formatHex(TemporalAggregatePartImage.of(12, lanes, changes, checkpoint).encode()),
          HexFormat.of().formatHex(part));
      for (long point = 0; point < 1L << 12; point += 17) {
        assertAnswer(parts, new byte[][] {part}, changes, lanes, point);
      }
    }
  }

  /**
   * What a read was not asked it does not read, and so it adds nothing for that lane: not what the
   * read before it left in the reader either. Here that is a number of present values which two parts
   * would add up to more than 64 bits hold.
   */
  @Test
  @Verifies("FMT-605")
  void aReadOfTotalsAddsNothingOfTheReadBeforeToALaneItWasNotAsked() {
    final List<Lane> lanes = List.of(SUM, SUM);
    final TemporalAggregateParts parts = parts(8, lanes);
    final TemporalAggregatePartImage image = new TemporalAggregatePartImage(8, lanes);
    image.endpoints.add(0L);
    image.counts.add(1L << 62);
    for (int lane = 0; lane < 2; lane++) {
      image.missing.get(lane).add(0L);
      image.sums.get(lane).add(BigInteger.ZERO);
    }
    final byte[] large = image.encode();
    final TemporalAggregateParts.Builder builder = parts.builder();
    builder.add(10, 20, new long[] {7, 9}, 0b11, 1);
    final byte[] small = builder.encode(true);
    for (final TemporalAggregateParts.Store store : List.of(store(large, small, small), lending(large, small, small))) {
      final TemporalAggregateParts.PointReader reader = parts.reader(store);
      assertEquals(1L << 62, reader.point(new long[] {1}, 15, null, 0b01, 0b01, 0).present(0));
      final AggregateSummary answer = reader.point(new long[] {2, 3}, 15, null, 0b10, 0b10, 0);
      assertEquals(2, answer.count());
      assertEquals(0, answer.present(0), "the first lane was not asked");
      assertEquals(BigInteger.ZERO, answer.sum(0));
      assertEquals(2, answer.present(1));
      assertEquals(BigInteger.valueOf(18), answer.sum(1));
    }
  }

  /**
   * The same for parts that are opened, as a read with extrema opens them: a reader keeps its opened
   * parts for the next read, and with them the bases that it described for the lanes of that read.
   * Two of them keep a base of missing values of 2^62 + 5 for the first lane. The next read does not
   * ask for that lane and must not put those bases under the records of its own two small parts.
   */
  @Test
  @Verifies("FMT-605")
  void aReadOfOpenedPartsAddsNothingOfTheReadsBeforeToALaneItWasNotAsked() {
    final List<Lane> lanes = List.of(ALL, ALL);
    final TemporalAggregateParts parts = parts(8, lanes);
    final TemporalAggregatePartImage image = new TemporalAggregatePartImage(8, lanes);
    image.endpoints.add(0L);
    image.counts.add((1L << 62) + 5);
    for (int lane = 0; lane < 2; lane++) {
      image.missing.get(lane).add((1L << 62) + 5);
      image.sums.get(lane).add(BigInteger.ZERO);
    }
    final byte[] large = image.encode();
    final TemporalAggregateParts.Builder builder = parts.builder();
    builder.add(10, 20, new long[] {7, 9}, 0b11, 1);
    final byte[] small = builder.encode(true);
    final TemporalAggregateParts.PointReader reader = parts.reader(store(large, small));
    // The second opened part reads the large one, then the first.
    assertEquals(1, reader.point(new long[] {2, 1}, 15, null, 0b01, 0, 0b01).present(0));
    assertEquals(0, reader.point(new long[] {1}, 15, null, 0b01, 0, 0b01).present(0));
    final AggregateSummary answer = reader.point(new long[] {2, 2}, 15, null, 0b10, 0b10, 0b10);
    assertEquals(2, answer.count());
    assertEquals(0, answer.present(0), "the first lane was not asked");
    assertEquals(2, answer.present(1));
    assertEquals(BigInteger.valueOf(18), answer.sum(1));
    assertEquals(9, answer.min(1));
    assertEquals(9, answer.max(1));
  }

  /**
   * What is asked of a lane is answered as in the answer for every lane, and what is not asked as for
   * a lane without records, over a checkpoint, a delta of candidates and a tail.
   */
  @Test
  @Verifies("FMT-605")
  void anAnswerForSomeLanesIsThePartOfTheWholeAnswer() {
    final List<Lane> lanes = List.of(ALL, SUM, EXTREMA, new Lane(false, false));
    final TemporalAggregateParts parts = parts(8, lanes);
    final TemporalAggregateParts.Builder checkpoint = parts.builder();
    final TemporalAggregateParts.Builder delta = parts.builder();
    final TemporalAggregateParts.SummaryBuilder tail = parts.summaryBuilder();
    for (int row = 0; row < 24; row++) {
      final long[] values = {row % 7 - 3L, row * -11L, row, 0};
      final long present = row % 5 == 0
          ? 0b0101
          : 0b1111;
      if (row < 12) {
        checkpoint.add(row * 5L, 250 - row, values, present, 1);
      } else if (row < 18) {
        delta.add(row * 5L, 250 - row, values, present, 1);
      } else {
        tail.add(row * 5L, 250 - row, values, present, 1);
      }
    }
    final byte[][] stored = {checkpoint.encode(true), delta.encode(false)};
    assertEquals(2, stored[1][0]);
    assertPartsOfTheWholeAnswer(parts, lanes, stored, tail.snapshot());
    assertPartsOfTheWholeAnswer(parts, lanes, stored, null);
  }

  private static void assertPartsOfTheWholeAnswer(final TemporalAggregateParts parts, final List<Lane> lanes,
      final byte[][] stored, final TemporalAggregateParts.@Nullable Delta tail) {
    final TemporalAggregateParts.PointReader reader = parts.reader(store(stored));
    final long[] ids = {1, 2};
    for (int point = 0; point < 256; point += 7) {
      final AggregateSummary whole = parts.point(store(stored), ids, point, tail);
      for (int asked = 0; asked < 1 << 12; asked += 37) {
        final long counted = asked & 15;
        final long added = asked >> 4 & 15;
        final long extremes = asked >> 8 & 15;
        final AggregateSummary answer = reader.point(ids, point, tail, counted, added, extremes);
        assertEquals(whole.count(), answer.count());
        for (int lane = 0; lane < 4; lane++) {
          final boolean sum = (added >> lane & 1) != 0;
          final boolean extrema = (extremes >> lane & 1) != 0 && lanes.get(lane).extrema();
          final long present = (counted >> lane & 1) != 0 || sum || (extremes >> lane & 1) != 0
              ? whole.present(lane)
              : 0;
          assertEquals(present, answer.present(lane), "lane " + lane + " of " + asked);
          assertEquals(sum
              ? whole.sum(lane)
              : BigInteger.ZERO, answer.sum(lane), "lane " + lane + " of " + asked);
          if (present == 0) {
            assertEquals(Long.MAX_VALUE, answer.min(lane));
            assertEquals(Long.MIN_VALUE, answer.max(lane));
          } else {
            assertEquals(extrema
                ? whole.min(lane)
                : 0, answer.min(lane), "lane " + lane + " of " + asked);
            assertEquals(extrema
                ? whole.max(lane)
                : 0, answer.max(lane), "lane " + lane + " of " + asked);
          }
        }
      }
    }
  }

  /**
   * A number with a byte of zero at its end is refused by the read that reads it. A read that was not
   * asked for its column answers, so it has not read it.
   */
  @Test
  @Verifies("FMT-605")
  void aPointReadReadsNoNumberItWasNotAskedFor() {
    final List<Lane> lanes = List.of(ALL, ALL);
    final TemporalAggregateParts parts = parts(8, lanes);
    final List<Change> changes =
        List.of(new Change(10, 20, List.of(7L, 70L), 1), new Change(12, 40, List.of(9L, 90L), 1));
    final long first = 1;
    final long second = 2;
    final long[] id = {1};
    // Tree: 3 + 2 * 2 + 1 + 2 * 3 octets and 5 + 2 * 3 + 1 + 2 * 2 numbers. The numbers of the second
    // lane are 8 (missing values), 9 and 10 (sum), 14 and 15 (values and excess counts).
    final Fixed tree = new Fixed(TemporalAggregatePartImage.of(8, lanes, changes, true).encode(), 3 + 14, 16);
    for (final int number : new int[] {8, 9, 10, 14, 15}) {
      final TemporalAggregateParts.PointReader reader = parts.reader(store(tree.longer(number)));
      assertThrows(IllegalStateException.class, () -> reader.point(id, 15));
      final AggregateSummary answer = reader.point(id, 15, null, first, first, first);
      assertEquals(2, answer.present(0));
      assertEquals(BigInteger.valueOf(16), answer.sum(0));
      assertEquals(7, answer.min(0));
      assertEquals(9, answer.max(0));
      assertEquals(0, answer.present(1));
      // Of the second lane: its sum needs the numbers 8 to 10, its extrema 8, 14 and 15.
      if (number > 10) {
        assertEquals(BigInteger.valueOf(160), reader.point(id, 15, null, 0, second, 0).sum(1));
        assertThrows(IllegalStateException.class, () -> reader.point(id, 15, null, 0, 0, second));
      } else if (number > 8) {
        assertEquals(90, reader.point(id, 15, null, second, 0, second).max(1));
        assertThrows(IllegalStateException.class, () -> reader.point(id, 15, null, 0, second, 0));
      } else {
        assertThrows(IllegalStateException.class, () -> reader.point(id, 15, null, second, 0, 0));
      }
    }
    // A read that asks for no extremum takes the totals without opening the part.
    for (final TemporalAggregateParts.Store one : List.of(store(tree.longer(8)), lending(tree.longer(8)))) {
      final AggregateSummary answer = parts.point(one, id, 15, null, first, first, 0);
      assertEquals(2, answer.present(0));
      assertEquals(BigInteger.valueOf(16), answer.sum(0));
      assertThrows(IllegalStateException.class, () -> parts.point(one, id, 15, null, first | second, first, 0));
    }
    for (final int number : new int[] {9, 10}) {
      for (final TemporalAggregateParts.Store one : List.of(store(tree.longer(number)), lending(tree.longer(number)))) {
        final AggregateSummary answer = parts.point(one, id, 15, null, first | second, first, 0);
        assertEquals(2, answer.present(1));
        assertEquals(BigInteger.valueOf(16), answer.sum(0));
        assertThrows(IllegalStateException.class, () -> parts.point(one, id, 15, null, first, second, 0));
      }
    }
    // The base of the record counts is number 4, that of the identities number 11. Before the first
    // endpoint no total is read, and without an asked extremum no node.
    final TemporalAggregateParts.PointReader counts = parts.reader(store(tree.longer(4)));
    assertEquals(0, counts.point(id, 9).count());
    assertThrows(IllegalStateException.class, () -> counts.point(id, 10));
    final TemporalAggregateParts.PointReader identities = parts.reader(store(tree.longer(11)));
    assertEquals(2, identities.point(id, 15, null, first | second, first | second, 0).count());
    assertThrows(IllegalStateException.class, () -> identities.point(id, 15, null, 0, 0, first));
    // Candidates: 3 + 2 * 2 + 2 * 2 octets and 3 + 2 * 3 + 2 numbers; number 10 is the base of the
    // candidate values of the second lane. Before the first endpoint no candidate is read.
    final Fixed candidates = new Fixed(TemporalAggregatePartImage.of(8, lanes, changes, false).encode(), 3 + 11, 11);
    final TemporalAggregateParts.PointReader delta = parts.reader(store(candidates.longer(10)));
    assertThrows(IllegalStateException.class, () -> delta.point(id, 15));
    assertEquals(9, delta.point(id, 15, null, first, first, first).max(0));
    assertEquals(0, delta.point(id, 9).count());
  }

  /**
   * A damaged vector or candidate is refused by the read that asks for its extrema. A read of the
   * extrema of another lane answers, so it has not read it.
   */
  @Test
  @Verifies("FMT-605")
  void aPointReadReadsNoExtremaItWasNotAskedFor() {
    final List<Lane> lanes = List.of(ALL, ALL);
    final TemporalAggregateParts parts = parts(8, lanes);
    // One node with a link width of one bit and, for each lane, a start of five bits and a size of one
    // bit; then two vectors of one value of eight bits, 7 and 9.
    final byte[] header = TemporalAggregatePartImage.header(1, 8, 2, List.of(0, 0, 0, 0, 0, 0, 0, 0, 1, 8, 0, 1, 8, 0),
        numbers(1, 1, 16, 0, 2, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0));
    for (final int start : new int[] {8, 9}) {
      final byte[] tree = Arrays.copyOf(header, header.length + 4);
      final int packed = 1 << 7 | start << 8 | 1 << 13 | 7 << 14 | 9 << 22;
      for (int at = 0; at < 4; at++) {
        tree[header.length + at] = (byte) (packed >>> 8 * at);
      }
      assertExtremaOfLanesAlone(parts, tree, start == 8);
    }
    final TemporalAggregatePartImage candidates =
        TemporalAggregatePartImage.of(8, lanes, List.of(new Change(10, 20, List.of(7L, 9L), 1)), false);
    assertExtremaOfLanesAlone(parts, candidates.encode(), true);
    candidates.candidates.getLast().replaceAll(row -> new Candidate(1, 1, row.value(), row.sign()));
    assertExtremaOfLanesAlone(parts, candidates.encode(), false);
  }

  private static void assertExtremaOfLanesAlone(final TemporalAggregateParts parts, final byte[] stored,
      final boolean secondIsWhole) {
    final long[] id = {1};
    final TemporalAggregateParts.PointReader reader = parts.reader(store(stored));
    assertEquals(7, reader.point(id, 15, null, 0, 0, 1).max(0));
    if (secondIsWhole) {
      assertEquals(9, reader.point(id, 15, null, 0, 0, 2).max(1));
    } else {
      assertThrows(IllegalStateException.class, () -> reader.point(id, 15, null, 0, 0, 2));
    }
  }

  /**
   * A vector or a candidate that breaks a rule is refused by the read that reads it. A read that was
   * not asked for the extrema of its lane answers, so it has not looked at it.
   */
  @Test
  @Verifies("FMT-605")
  void aPointReadReadsNoVectorAndNoCandidateItWasNotAskedFor() {
    final List<Lane> lanes = List.of(EXTREMA, EXTREMA);
    final TemporalAggregateParts parts = parts(8, lanes);
    final long first = 1;
    final long second = 2;
    final long[] id = {1};
    // One node whose two vectors have one entry of eight bits each in a table of sixteen: links of one
    // bit, then for each lane five bits of the start and one of the size. The second vector starts at
    // bit 8, and in the damaged part at bit 16, behind the table.
    final String start = HexFormat.of()
                                  .formatHex(TemporalAggregatePartImage.header(1, 8, 2,
                                      List.of(0, 0, 0, 0, 0, 0, 1, 8, 0, 1, 8, 0),
                                      numbers(0, 1, 16, 0, 0, 0, 0, 1, 0, 0, 0, 0)));
    final TemporalAggregateParts.PointReader whole = parts.reader(store(hex(start + "80280000")));
    assertEquals(0, whole.point(id, 15).count());
    final TemporalAggregateParts.PointReader vector = parts.reader(store(hex(start + "80300000")));
    assertThrows(IllegalStateException.class, () -> vector.point(id, 15));
    assertThrows(IllegalStateException.class, () -> vector.point(id, 15, null, 0, 0, second));
    assertEquals(0, vector.point(id, 15, null, 0, 0, first).count());
    // Candidates: the second candidate of the second lane ends before it begins.
    final List<Change> changes =
        List.of(new Change(10, 20, List.of(7L, 70L), 1), new Change(12, 40, List.of(9L, 90L), 1));
    final TemporalAggregatePartImage image = TemporalAggregatePartImage.of(8, lanes, changes, false);
    image.candidates.get(1).set(1, new Candidate(2, 1, 90, 1));
    final TemporalAggregateParts.PointReader candidate = parts.reader(store(image.encode()));
    assertThrows(IllegalStateException.class, () -> candidate.point(id, 15));
    assertThrows(IllegalStateException.class, () -> candidate.point(id, 15, null, 0, 0, second));
    final AggregateSummary answer = candidate.point(id, 15, null, 0, 0, first);
    assertEquals(7, answer.min(0));
    assertEquals(9, answer.max(0));
  }

  private static TemporalAggregatePartImage treeImage() {
    return TemporalAggregatePartImage.of(8, List.of(ALL),
        List.of(new Change(10, 20, List.of(7L), 1), new Change(12, 40, List.of(9L), 1)), true);
  }

  private static TemporalAggregatePartImage candidateImage() {
    return TemporalAggregatePartImage.of(8, List.of(ALL),
        List.of(new Change(10, 20, List.of(7L), 1), new Change(12, 40, List.of(9L), 1)), false);
  }

  private static void refused(final byte[] stored) {
    refused(stored, 15);
  }

  private static void refused(final byte[] stored, final long point) {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    assertThrows(IllegalStateException.class, () -> point(parts, point, stored));
  }

  /**
   * A read of totals borrows the chunk from its leaf. If the leaf was given to other content
   * meanwhile, what was read counts for nothing: neither a refusal nor a row of that content reaches
   * the answer.
   */
  @Test
  @Verifies("FMT-605")
  void aLentChunkThatChangedHandsIsReadAgain() {
    final List<Lane> lanes = List.of(SUM);
    final TemporalAggregateParts parts = parts(8, lanes);
    final List<Change> live =
        List.of(new Change(10, 20, Arrays.asList(7L), 1), new Change(12, 30, Arrays.asList(5L), 1));
    final byte[] stored = TemporalAggregatePartImage.of(8, lanes, live, true).encode();
    final byte[] another = TemporalAggregatePartImage
                                                     .of(8, lanes,
                                                         List.of(new Change(0, 200, Arrays.asList(1_000L), 1),
                                                             new Change(1, 201, Arrays.asList(2_000L), 1)),
                                                         true)
                                                     .encode();
    final List<byte[]> others = List.of(new byte[0], new byte[] {1}, new byte[64], another, hex(CANDIDATES),
        Arrays.copyOf(stored, stored.length - 1), Arrays.copyOf(stored, stored.length + 1),
        changed(stored, bytes -> bytes[1] ^= 1));
    for (final byte[] other : others) {
      for (final int times : new int[] {1, 15}) {
        final Lending store = lending(stored).changeHands(other, times);
        assertTotals(parts.point(store, new long[] {1}, 15, null, 1, 1, 0), live, lanes, 15);
        assertEquals(times + 1, store.lent());
      }
      // A leaf that never holds still is given up, with nothing of it in an answer.
      final Lending restless = lending(stored).changeHands(other, 16);
      assertEquals("Temporal aggregate leaf did not stabilize", assertThrows(IllegalStateException.class,
          () -> parts.point(restless, new long[] {1}, 15, null, 1, 1, 0)).getMessage());
      assertEquals(16, restless.lent());
    }
    // A part of several chunks is copied where it was lent, and read as before.
    final List<Change> many = new ArrayList<>();
    for (int i = 0; i < 255; i++) {
      many.add(new Change(i, 255, Arrays.asList((long) i << 50), 1));
    }
    final byte[] large = TemporalAggregatePartImage.of(8, lanes, many, true).encode();
    assertTrue(large.length > TemporalAggregateParts.CHUNK_BYTES, large.length + " bytes");
    final Lending chunks = lending(large).changeHands(another, 2);
    assertTotals(parts.point(chunks, new long[] {1}, 100, null, 1, 1, 0), many, lanes, 100);
    assertEquals(3, chunks.lent());
  }

  /** Refused by a read of every lane and by a read of totals only. */
  private static void refusedHeader(final byte[] stored) {
    refused(stored);
    refusedByTotals(stored);
  }

  /** Refused by a read that asks for totals only, which takes them without opening the part. */
  private static void refusedByTotals(final byte[] stored) {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    final var storeValue = store(stored);
    assertThrows(IllegalStateException.class, () -> parts.point(storeValue, new long[] {1}, 15, null, 1, 1, 0));
    final Lending lending = lending(stored);
    assertThrows(IllegalStateException.class, () -> parts.point(lending, new long[] {1}, 15, null, 1, 1, 0));
    assertEquals(1, lending.lent(), "stored bytes are refused at once");
  }

  private static void refusedByFold(final byte[] stored) {
    final TemporalAggregateParts.Builder folded = parts(8, List.of(ALL)).builder();
    final var storeValue = store(stored);
    assertThrows(IllegalStateException.class, () -> folded.merge(storeValue, 1));
  }

  private static byte[] changed(final byte[] stored, final Consumer<byte[]> damage) {
    final byte[] copy = stored.clone();
    damage.accept(copy);
    return copy;
  }

  @Test
  @Verifies("FMT-404")
  @Verifies("FMT-604")
  void headersThatDoNotFitTheDeclarationAreRefused() {
    for (final byte[] stored : List.of(treeImage().encode(), candidateImage().encode())) {
      for (final int kind : new int[] {0, 3, 0x54, 255}) {
        refusedHeader(changed(stored, bytes -> bytes[0] = (byte) kind));
      }
      refusedHeader(changed(stored, bytes -> bytes[1] = 9));
      refusedHeader(changed(stored, bytes -> bytes[2] = 2));
      refusedHeader(changed(stored, bytes -> bytes[2] = 0));
    }
    // The first bytes of the eight-byte form: the magic TAP1 or TAD1, then the height.
    refusedHeader(hex("54415031 00000008" + "00".repeat(56)));
    refusedHeader(hex("54414431 00000008" + "00".repeat(56)));
  }

  @Test
  @Verifies("FMT-604")
  void everyTruncationAndExtensionIsRefused() {
    for (final byte[] stored : List.of(treeImage().encode(), candidateImage().encode())) {
      for (int length = 0; length < stored.length; length++) {
        refusedHeader(Arrays.copyOf(stored, length));
      }
      refusedHeader(Arrays.copyOf(stored, stored.length + 1));
    }
  }

  @Test
  @Verifies("FMT-604")
  void aMissingOrShortLaterChunkIsRefused() {
    final TemporalAggregateParts parts = parts(14, List.of(ALL));
    final TemporalAggregateParts.Builder builder = parts.builder();
    for (int row = 0; row < 400; row++) {
      builder.add(row * 3L, 16_000 - row, new long[] {row * 0x0123_4567_89ABL}, 1, 1);
    }
    final byte[] stored = builder.encode(true);
    assertTrue(TemporalAggregateParts.chunkCount(stored.length) > 2);
    final TemporalAggregateParts.Store shortened = (part, chunk) -> {
      final byte[] bytes = TemporalAggregateParts.chunk(stored, chunk);
      return chunk == 0
          ? bytes
          : Arrays.copyOf(bytes, bytes.length - 1);
    };
    final var builderValue = parts.builder();
    assertThrows(IllegalStateException.class, () -> builderValue.merge(shortened, 1));
    final var builderValue2 = parts.builder();
    assertThrows(RuntimeException.class, () -> builderValue2.merge((part, chunk) -> chunk == 0
        ? TemporalAggregateParts.chunk(stored, chunk)
        : null, 1));
  }

  @Test
  @Verifies("FMT-604")
  void countsOutsideTheirLimitsAreRefused() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    // 2^31 - 1 endpoints or nodes of no bit each, which a few bytes can say, and one more.
    assertEquals(1, point(parts, 15, counted(Integer.MAX_VALUE, 0, 0)).count());
    refusedHeader(counted(Integer.MAX_VALUE + 1L, 0, 0));
    refusedHeader(counted(1L << 40, 0, 0));
    refusedHeader(counted(-1, 0, 0));
    final long vectorBits = (long) Integer.MAX_VALUE * 8;
    refusedHeader(counted(1, Integer.MAX_VALUE + 1L, 0));
    refusedHeader(counted(1, 1, vectorBits + 1));
    refusedHeader(counted(1, 1, -1));
    // The bases of coordinates and identities are below 2^63.
    final byte[] coordinates =
        TemporalAggregatePartImage.header(1, 8, 1, octets(0, 0), numbers(1, 0, 0, Long.MIN_VALUE, 2, 2, 0, 0, 0, 0, 0));
    refused(coordinates, 255);
    refusedByTotals(coordinates);
    // The base may be the end of the domain, where an interval can end: no coordinate has a row then.
    // One beyond it is refused.
    final byte[] atTheEnd =
        TemporalAggregatePartImage.header(1, 8, 1, octets(0, 0), numbers(1, 0, 0, 256, 2, 2, 0, 0, 0, 0, 0));
    assertEquals(0, point(parts, 255, atTheEnd).count());
    assertEquals(0, parts.point(store(atTheEnd), new long[] {1}, 255, null, 1, 1, 0).count());
    assertEquals(0, parts.point(lending(atTheEnd), new long[] {1}, 255, null, 1, 1, 0).count());
    final byte[] beyondTheEnd =
        TemporalAggregatePartImage.header(1, 8, 1, octets(0, 0), numbers(1, 0, 0, 257, 2, 2, 0, 0, 0, 0, 0));
    refused(beyondTheEnd, 255);
    refusedByTotals(beyondTheEnd);
    final byte[] identities =
        TemporalAggregatePartImage.header(1, 8, 1, octets(0, 0), numbers(0, 1, 0, 0, 0, 0, 0, 0, Long.MIN_VALUE, 0, 0));
    refused(zeros(identities, 2));
    // A read of totals does not read the base of the identities.
    assertEquals(0, parts.point(store(zeros(identities, 2)), new long[] {1}, 15, null, 1, 1, 0).count());
    assertEquals(0, point(parts, 15, zeros(counted(0, 1, 0), 2)).count());
  }

  /** The limit of each of the nine octets of a tree part, and of the seven of a candidate part. */
  @Test
  @Verifies("FMT-604")
  void octetsAboveTheirLimitsAreRefused() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    final int[] limits = {62, 63, 64, 64, 128, 63, 31, 64, 64};
    for (int octet = 0; octet < limits.length; octet++) {
      // One endpoint and one node: a column of this width has one field. Values and excess counts lie
      // in the vectors, of which there are none.
      final long bits = 2 + (octet == 0 || octet > 6
          ? 0
          : limits[octet]);
      final List<BigInteger> numbers = numbers(1, 1, 0, 0, 2, 2, 0, 0, 1, 0, 0);
      final byte[] atLimit =
          zeros(TemporalAggregatePartImage.header(1, 8, 1, octets(octet, limits[octet]), numbers), bits);
      assertEquals(1, point(parts, 15, atLimit).count());
      // The limits are the same for a read of totals, which takes them without opening the part.
      assertEquals(1, parts.point(store(atLimit), new long[] {1}, 15, null, 1, 1, 0).count(), "octet " + octet);
      assertEquals(1, parts.point(lending(atLimit), new long[] {1}, 15, null, 1, 1, 0).count(), "octet " + octet);
      for (final int above : new int[] {limits[octet] + 1, 127, 128, 129, 255}) {
        if (above > limits[octet]) {
          final long needed = bits == 2
              ? 2
              : 2 + above;
          final byte[] damaged =
              zeros(TemporalAggregatePartImage.header(1, 8, 1, octets(octet, above), numbers), needed);
          refusedHeader(damaged);
          refusedByFold(damaged);
        }
      }
    }
    // Kind 2: shift, coordinates, record counts, missing values, sums, candidates and their values.
    final int[] candidateLimits = {62, 63, 64, 64, 128, 64, 64};
    for (int octet = 0; octet < candidateLimits.length; octet++) {
      for (final int above : new int[] {candidateLimits[octet] + 1, 127, 128, 129, 255}) {
        if (above > candidateLimits[octet]) {
          final List<Integer> octets = new ArrayList<>(Collections.nCopies(7, 0));
          octets.set(octet, above);
          final byte[] damaged = TemporalAggregatePartImage.header(2, 8, 1, octets, numbers(2, 0, 0, 0, 0, 0, 0));
          refusedHeader(damaged);
          refusedHeader(zeros(damaged, 2L * above));
          refusedHeader(zeros(damaged, 3L * above));
        }
      }
    }
  }

  /** What a part of every kind has before its numbers, and where the lengths lie in it. */
  private record Fixed(byte[] stored, int lengths, int numbers) {
    /** The numbers that a read of totals reads: all but the bases of nodes, vectors and candidates. */
    private int totals() {
      return stored[0] == 1
          ? 8
          : 6;
    }

    private int end() {
      return lengths + (numbers + 1) / 2;
    }

    private int length(final int number) {
      return stored[lengths + number / 2] >> 4 * (number % 2) & 15;
    }

    /** The first byte behind a number. */
    private int behind(final int number) {
      int at = end();
      for (int before = 0; before <= number; before++) {
        at += length(before);
      }
      return at;
    }

    /** The part with one byte of zero more at the end of a number, and the length that says so. */
    private byte[] longer(final int number) {
      final int at = behind(number);
      final byte[] changed = new byte[stored.length + 1];
      System.arraycopy(stored, 0, changed, 0, at);
      System.arraycopy(stored, at, changed, at + 1, stored.length - at);
      changed[lengths + number / 2] += (byte) (1 << 4 * (number % 2));
      return changed;
    }

    /**
     * The part with a number of {@code length} bytes, 9 to 15, where one of at most 8 was: its length
     * says so, and the bytes it lacks follow the number, so that every later number and the packed
     * region lie where the lengths put them and the part has the length that its counts give.
     */
    private byte[] inflated(final int number, final int length) {
      final int at = behind(number);
      final int more = length - length(number);
      final byte[] changed = new byte[stored.length + more];
      System.arraycopy(stored, 0, changed, 0, at);
      Arrays.fill(changed, at, at + more, (byte) 0xFF);
      System.arraycopy(stored, at, changed, at + more, stored.length - at);
      final int shift = 4 * (number % 2);
      changed[lengths + number / 2] = (byte) (changed[lengths + number / 2] & ~(15 << shift) | length << shift);
      return changed;
    }
  }

  /** Two records in one lane with a sum and extrema: nine octets and eleven numbers. */
  private static Fixed treeFixed() {
    return new Fixed(treeImage().encode(), 3 + 9, 11);
  }

  /** The same records as candidates: seven octets and seven numbers. */
  private static Fixed candidateFixed() {
    return new Fixed(candidateImage().encode(), 3 + 7, 7);
  }

  @Test
  @Verifies("FMT-604")
  void everyChangedBitOfThePreludeAndTheLengthsIsRefused() {
    for (final Fixed fixed : List.of(treeFixed(), candidateFixed())) {
      assertEquals(2, point(parts(8, List.of(ALL)), 15, fixed.stored()).count());
      for (int bit = 0; bit < fixed.end() * 8; bit++) {
        if (bit < 3 * 8 || bit >= fixed.lengths() * 8) {
          final int at = bit;
          final byte[] damaged = changed(fixed.stored(), bytes -> bytes[at / 8] ^= (byte) (1 << at % 8));
          refusedHeader(damaged);
          refusedByFold(damaged);
        }
      }
    }
  }

  @Test
  @Verifies("FMT-604")
  void lengthsOutsideTheirFormAreRefused() {
    for (final Fixed fixed : List.of(treeFixed(), candidateFixed())) {
      // Both fixtures have an odd count of numbers, so the last high half belongs to none.
      for (int half = 1; half < 16; half++) {
        final int value = half << 4;
        refusedHeader(changed(fixed.stored(), bytes -> bytes[fixed.end() - 1] |= (byte) value));
      }
      for (int number = 0; number < fixed.numbers(); number++) {
        for (int length = 9; length < 16; length++) {
          final int at = fixed.lengths() + number / 2;
          final int shift = 4 * (number % 2);
          final int value = length;
          refusedHeader(
              changed(fixed.stored(), bytes -> bytes[at] = (byte) (bytes[at] & ~(15 << shift) | value << shift)));
        }
        // A number of nine bytes or more is refused where the part has the bytes for it, too: no rule
        // of the lengths of the part or of its counts refuses it then.
        for (int length = 9; length < 16; length++) {
          refusedHeader(fixed.inflated(number, length));
        }
        // A number of one byte more, which is zero, is the same number in a second form.
        final byte[] longer = fixed.longer(number);
        refused(longer);
        refusedByFold(longer);
        // A read of totals reads the numbers up to the bases of the sums, and no base of the extrema.
        if (number < fixed.totals()) {
          refusedByTotals(longer);
        } else {
          assertEquals(2, parts(8, List.of(ALL)).point(store(longer), new long[] {1}, 15, null, 1, 1, 0).count());
        }
      }
    }
  }

  /**
   * A reader answers every point for itself: not what it had collected for a point that was refused,
   * or that asked for no extrema, reaches the next one.
   */
  @Test
  @Verifies("FMT-605")
  void aPointLeavesNothingForTheNextOneOfItsReader() {
    final List<Lane> lanes = List.of(ALL);
    final TemporalAggregateParts parts = parts(8, lanes);
    final byte[] small =
        TemporalAggregatePartImage.of(8, lanes, List.of(new Change(10, 20, List.of(-7L), 1)), true).encode();
    final byte[] middle =
        TemporalAggregatePartImage.of(8, lanes, List.of(new Change(10, 20, List.of(50L), 1)), true).encode();
    final byte[] large =
        TemporalAggregatePartImage.of(8, lanes, List.of(new Change(10, 20, List.of(700L), 1)), true).encode();
    final long all = -1L;
    final TemporalAggregateParts.PointReader reader = parts.reader(store(small, middle, large, new byte[20]));
    assertOnlyFifty(reader);
    assertEquals(700, reader.point(new long[] {1, 3}, 15).max(0));
    assertOnlyFifty(reader);
    assertThrows(IllegalStateException.class, () -> reader.point(new long[] {1, 3, 4}, 15));
    assertOnlyFifty(reader);

    final TemporalAggregateParts.SummaryBuilder more = parts.summaryBuilder();
    more.add(10, 20, new long[] {-9}, 1, 1);
    more.add(12, 20, new long[] {900}, 1, 1);
    assertEquals(3, reader.point(new long[] {2}, 15, more.snapshot(), all, all, 0).count());
    assertOnlyFifty(reader);

    // It adds one record and takes away three, where the part has one.
    final TemporalAggregateParts.SummaryBuilder less = parts.summaryBuilder();
    less.add(10, 20, new long[] {-9}, 1, 1);
    for (long value = 900; value < 903; value++) {
      less.add(12, 20, new long[] {value}, 1, -1);
    }
    for (final long extremes : new long[] {0, all}) {
      assertThrows(IllegalStateException.class,
          () -> reader.point(new long[] {2}, 15, less.snapshot(), all, all, extremes));
      assertOnlyFifty(reader);
    }
  }

  private static void assertOnlyFifty(final TemporalAggregateParts.PointReader reader) {
    final AggregateSummary answer = reader.point(new long[] {2}, 15);
    assertEquals(1, answer.count());
    assertEquals(1, answer.present(0));
    assertEquals(50, answer.sumLongExact(0));
    assertEquals(50, answer.min(0));
    assertEquals(50, answer.max(0));
  }

  /**
   * A length above 8 with as many bytes as it says. A read checks every length first, also that of a
   * number it was not asked for.
   */
  @Test
  @Verifies("FMT-604")
  void aNumberOfMoreThanEightBytesIsRefusedByEveryRead() {
    final List<Lane> lanes = List.of(ALL, ALL);
    final TemporalAggregateParts parts = parts(8, lanes);
    final byte[] stored = TemporalAggregatePartImage
                                                    .of(8, lanes,
                                                        List.of(new Change(10, 20, List.of(7L, 70L), 1),
                                                            new Change(12, 40, List.of(9L, 90L), 1)),
                                                        true)
                                                    .encode();
    final long[] id = {1};
    // The numbers of the second lane, as in aPointReadReadsNoNumberItWasNotAskedFor.
    for (final int number : new int[] {8, 9, 10, 14, 15}) {
      for (int length = 9; length < 16; length++) {
        Fixed longer = new Fixed(stored, 3 + 14, 16);
        while (longer.length(number) < length) {
          longer = new Fixed(longer.longer(number), 3 + 14, 16);
        }
        longer.stored()[longer.behind(number) - 1] = 1;
        for (final TemporalAggregateParts.Store one : List.of(store(longer.stored()), lending(longer.stored()))) {
          assertThrows(IllegalStateException.class, () -> parts.point(one, id, 15, null, 1, 1, 1));
          assertThrows(IllegalStateException.class, () -> parts.point(one, id, 15, null, 1, 1, 0));
        }
      }
    }
  }

  /**
   * Any byte before the packed region may be damaged. The read then gives an answer, which the page
   * checksum has to catch, or it refuses the part; it never fails in another way.
   */
  @Test
  @Verifies("FMT-604")
  void noChangedByteBeforeThePackedRegionFailsInAnotherWayThanARefusal() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    for (final Fixed fixed : List.of(treeFixed(), candidateFixed())) {
      int answers = 0;
      int refusals = 0;
      for (int at = 0; at < fixed.behind(fixed.numbers() - 1); at++) {
        for (int value = 0; value < 256; value++) {
          if (value == (fixed.stored()[at] & 255)) {
            continue;
          }
          final int index = at;
          final int changedTo = value;
          final byte[] damaged = changed(fixed.stored(), bytes -> bytes[index] = (byte) changedTo);
          try {
            for (final long point : new long[] {0, 10, 15, 30, 255}) {
              point(parts, point, damaged);
              parts.point(store(damaged), new long[] {1}, point, null, 1, 1, 0);
              parts.point(lending(damaged), new long[] {1}, point, null, 1, 1, 0);
            }
            final TemporalAggregateParts.Builder folded = parts.builder();
            folded.merge(store(damaged), 1);
            folded.encode(false);
            answers++;
          } catch (final IllegalStateException _) {
            refusals++;
          }
        }
      }
      assertTrue(answers > 0 && refusals > answers, answers + " answers and " + refusals + " refusals");
    }
  }

  @Test
  @Verifies("FMT-604")
  void candidatesOutsideTheirLimitsAreRefused() {
    final TemporalAggregatePartImage many = candidateImage();
    while (many.candidates.getFirst().size() < 65) {
      many.candidates.getFirst().add(many.candidates.getFirst().getLast());
    }
    refused(many.encode());
    final TemporalAggregatePartImage alone = candidateImage();
    for (final List<?> table : List.of(alone.endpoints, alone.counts, alone.missing.getFirst(),
        alone.sums.getFirst())) {
      table.subList(1, table.size()).clear();
    }
    alone.candidates.getFirst().replaceAll(row -> new Candidate(0, 0, row.value(), row.sign()));
    refused(alone.encode());
    for (final Candidate damaged : List.of(new Candidate(2, 2, 9, 1), new Candidate(2, 1, 9, 1),
        new Candidate(0, 0, 9, 1))) {
      final TemporalAggregatePartImage image = candidateImage();
      image.candidates.getFirst().set(1, damaged);
      refused(image.encode());
      refusedByFold(image.encode());
    }
    final TemporalAggregatePartImage descending = candidateImage();
    descending.candidates.getFirst().add(descending.candidates.getFirst().removeFirst());
    refused(descending.encode());
    // Five endpoints give ranks of three bits, so ranks 5 to 7 name no endpoint.
    final TemporalAggregatePartImage beyond =
        TemporalAggregatePartImage.of(8, List.of(ALL), List.of(new Change(10, 20, List.of(7L), 1),
            new Change(12, 40, List.of(9L), 1), new Change(12, 50, List.of(9L), 1)), false);
    assertEquals(5, beyond.endpoints.size());
    beyond.candidates.getFirst().set(0, new Candidate(0, 5, 7, 1));
    refused(beyond.encode());
    refusedByFold(beyond.encode());
  }

  @Test
  @Verifies("FMT-604")
  void damagedTreeNodesAreRefused() {
    // Every node of the way to coordinate 15 that is not a leaf sends the read back to the root.
    final TemporalAggregatePartImage cycle = treeImage();
    cycle.nodes.replaceAll(node -> new Node(node.id(), 0, 0, node.vectors()));
    refused(cycle.encode());
    final TemporalAggregatePartImage outside = treeImage();
    outside.nodes.replaceAll(node -> new Node(node.id(), beyond(outside), beyond(outside), node.vectors()));
    refused(outside.encode());
    for (final long id : new long[] {0, 512, Long.MAX_VALUE}) {
      final TemporalAggregatePartImage identity = treeImage();
      final Node root = identity.nodes.getFirst();
      identity.nodes.set(0, new Node(id, root.left(), root.right(), root.vectors()));
      refused(identity.encode());
      // A fold reads the identity of every node.
      refusedByFold(identity.encode());
    }
  }

  /** A child number the link width can hold and the node table cannot. */
  private static int beyond(final TemporalAggregatePartImage image) {
    final int largest = (1 << TemporalAggregatePartImage.bits(image.nodes.size())) - 2;
    assertTrue(largest >= image.nodes.size());
    return largest;
  }

  @Test
  @Verifies("FMT-604")
  void damagedVectorsAreRefused() {
    final TemporalAggregatePartImage image = TemporalAggregatePartImage.of(8, List.of(ALL),
        List.of(new Change(0, 256, List.of(7L), 1), new Change(0, 256, List.of(9L), 1)), true);
    // The one node stores its vector's start and size last, two bits each, before the two entries.
    final byte[] stored = image.encode();
    assertEquals(9, point(parts(8, List.of(ALL)), 15, stored).max(0));
    final int bits = stored.length * 8;
    int refusals = 0;
    for (int bit = bits - 16; bit < bits; bit++) {
      final int at = bit;
      final byte[] damaged = changed(stored, bytes -> bytes[at / 8] ^= (byte) (1 << at % 8));
      try {
        point(parts(8, List.of(ALL)), 15, damaged);
      } catch (final IllegalStateException _) {
        refusals++;
      }
    }
    assertTrue(refusals > 0);
    // One node with a vector of one entry of eight bits in a table of eight: it may start at bit 0
    // only.
    final String vector = HexFormat.of()
                                   .formatHex(TemporalAggregatePartImage.header(1, 8, 1,
                                       List.of(0, 0, 0, 0, 0, 0, 1, 8, 0), numbers(0, 1, 8, 0, 0, 0, 0, 0, 1, 0, 0)));
    assertEquals(0, point(parts(8, List.of(ALL)), 15, hex(vector + "4000")).count());
    refused(hex(vector + "4400"));
    // A table without a bit per entry can hold one entry only: 2^31 - 1 would be a silent loop.
    refused(hex(HexFormat.of()
                         .formatHex(TemporalAggregatePartImage.header(1, 8, 1, octets(6, 31),
                             numbers(0, 1, 0, 0, 0, 0, 0, 0, 1, 14, 0)))
        + "fcffffff01"));
  }

  @Test
  @Verifies("FMT-604")
  void endpointsOutOfOrderOrOutsideTheDomainAreRefusedByAFold() {
    for (final List<Long> endpoints : List.of(List.of(20L, 10L), List.of(10L, 10L), List.of(10L, 257L))) {
      final TemporalAggregatePartImage image = new TemporalAggregatePartImage(8, List.of(ALL));
      for (int row = 0; row < 2; row++) {
        image.endpoints.add(endpoints.get(row));
        image.counts.add(1L - row);
        image.missing.getFirst().add(0L);
        image.sums.getFirst().add(BigInteger.valueOf(row));
      }
      refusedByFold(image.encode());
    }
  }

  /**
   * The last endpoint of a part may start in its last eight bytes. The place of a further chunk
   * begins there, but nothing of one is stored: the endpoint is read in the last chunk that there is.
   * A part of one chunk of exactly 2,048 bytes and one of two chunks, 4,088 bytes, each with 18 bytes
   * in front of endpoints of 14 and of 12 bits.
   */
  @Test
  @Verifies("FMT-604")
  void anEndpointInTheLastEightBytesOfAPartIsReadInItsLastChunk() {
    for (final int[] shape : new int[][] {{14, 1160, 2048}, {12, 2713, 4088}}) {
      final int height = shape[0];
      final int endpoints = shape[1];
      final List<Lane> lanes = List.of(EXTREMA);
      final TemporalAggregatePartImage image = new TemporalAggregatePartImage(height, lanes);
      for (int row = 0; row < endpoints; row++) {
        // The last coordinate of the domain makes the width of the column the smallest one.
        image.endpoints.add(row == endpoints - 1
            ? (1L << height) - 1
            : row);
        image.counts.add(0L);
        image.missing.getFirst().add(0L);
      }
      final byte[] stored = image.encode();
      assertEquals(shape[2], stored.length);
      assertEquals(height, stored[4], "bits of a coordinate");
      assertEquals(TemporalAggregateParts.chunkCount(stored.length), 1 + (stored.length - 1) / 2048);
      final long lastStart = 18L * Byte.SIZE + (endpoints - 1L) * height;
      assertTrue(lastStart >= (stored.length - 8L) * Byte.SIZE, "the last endpoint starts at bit " + lastStart);
      final TemporalAggregateParts parts = parts(height, lanes);
      for (final long point : new long[] {0, endpoints - 5, endpoints - 2, endpoints, (1L << height) - 1}) {
        final AggregateSummary answer = point(parts, point, stored);
        assertEquals(0, answer.count(), "point " + point);
        assertEquals(0, answer.present(0), "point " + point);
        assertEquals(0, parts.point(lending(stored), new long[] {1}, point, null, 1, 0, 0).count());
      }
      final TemporalAggregateParts.Builder folded = parts.builder();
      folded.merge(store(stored), 1);
      assertTrue(folded.isEmpty(), "endpoints at which nothing changes");
    }
  }

  /**
   * The chunk of an endpoint is found by the first endpoint that starts after the start of each
   * chunk. Where the last endpoint starts with a chunk, or one bit before one, no endpoint starts
   * after that place: the search must end with the chunk before, and must not take the record counts
   * that follow the endpoints for a coordinate. A part of two chunks and one of six, with 10 bytes in
   * front of 1,161 endpoints of 14 bits and of 2,812 endpoints of 29 bits; the record counts change
   * with every endpoint, so that the row beside the right one has another answer.
   */
  @Test
  @Verifies("FMT-604")
  void theLastEndpointAtTheStartOfAChunkEndsTheSearchForAChunk() {
    final long stride = 2040L * Byte.SIZE;
    for (final int[] shape : new int[][] {{14, 1161, 0, 2}, {29, 2812, (int) stride - 1, 6}}) {
      final int height = shape[0];
      final int endpoints = shape[1];
      final List<Lane> lanes = List.of();
      final TemporalAggregatePartImage image = new TemporalAggregatePartImage(height, lanes);
      for (int row = 0; row < endpoints; row++) {
        image.endpoints.add(row == endpoints - 1
            ? (1L << height) - 1
            : row);
        image.counts.add((long) (row & 1));
      }
      final byte[] stored = image.encode();
      final int header = stored.length - (endpoints * (height + 1) + 7) / 8;
      assertEquals(HEADER, header, "bytes in front of the endpoints");
      assertEquals(height, stored[4], "bits of a coordinate");
      final long lastStart = (long) header * Byte.SIZE + (endpoints - 1L) * height;
      assertEquals(shape[2], lastStart % stride, "the last endpoint starts at bit " + lastStart);
      assertEquals(shape[3], TemporalAggregateParts.chunkCount(stored.length));
      final TemporalAggregateParts parts = parts(height, lanes);
      for (final long point : new long[] {0, 1, endpoints - 3, endpoints - 2, endpoints - 1, endpoints,
          (1L << height - 1) + 3, (1L << height) - 2, (1L << height) - 1}) {
        final int through = point == (1L << height) - 1
            ? endpoints
            : (int) Math.min(point + 1, endpoints - 1);
        assertEquals(image.counts.get(through - 1), point(parts, point, stored).count(), "point " + point);
      }
    }
  }

  /**
   * A fold turns the prefixes of a part into differences again and adds those. The difference of two
   * prefixes of one part fits where the part was built from it; a prefix added before the one in
   * front of it is taken away can pass the limit of a count that the sum keeps.
   */
  @Test
  @Verifies("FMT-604")
  void aFoldAddsTheDifferenceOfTwoPrefixesAndNotOneAfterTheOther() {
    final List<Lane> lanes = List.of();
    final TemporalAggregateParts parts = parts(8, lanes);
    final byte[][] stored = new byte[2][];
    final long[][] prefixes = {{-2, Long.MAX_VALUE - 2, 0}, {2, 1, 0}};
    for (int part = 0; part < 2; part++) {
      final TemporalAggregatePartImage image = new TemporalAggregatePartImage(8, lanes);
      image.tree = false;
      for (int row = 0; row < 3; row++) {
        image.endpoints.add(10L * (row + 1));
        image.counts.add(prefixes[part][row]);
      }
      stored[part] = image.encode();
    }
    final TemporalAggregateParts.Builder folded = parts.builder();
    folded.merge(store(stored), 1);
    folded.merge(store(stored), 2);
    final byte[] checkpoint = folded.encode(true);
    assertEquals(0, point(parts, 9, checkpoint).count());
    assertEquals(0, point(parts, 10, checkpoint).count());
    assertEquals(Long.MAX_VALUE - 1, point(parts, 20, checkpoint).count());
    assertEquals(Long.MAX_VALUE - 1, point(parts, 29, checkpoint).count());
    assertEquals(0, point(parts, 30, checkpoint).count());
    // A count that does not fit is still refused: twice the first part.
    final TemporalAggregateParts.Builder beyond = parts.builder();
    beyond.merge(store(stored), 1);
    final var first = store(stored);
    assertThrows(ArithmeticException.class, () -> beyond.merge(first, 1));
  }

  /**
   * A stored coordinate is a difference to a base, shifted. A fold shifts it back, and a coordinate
   * beyond the domain would lose its upper bits there and come back inside the domain. One record in
   * [4, 5) of a domain of 2^62: with a shift of 62 the base lies beyond the domain, with a shift of
   * 60 only the second endpoint does.
   */
  @Test
  @Verifies("FMT-604")
  void aShiftThatTakesAnEndpointOutOfTheDomainIsRefused() {
    final List<Lane> lanes = List.of(new Lane(false, false));
    final TemporalAggregateParts parts = parts(62, lanes);
    final TemporalAggregateParts.Builder builder = parts.builder();
    builder.add(4, 5, new long[1], 1, 1);
    final byte[] stored = builder.encode(true);
    assertEquals(0, stored[3], "the shift");
    assertEquals(1, point(parts, 4, stored).count());
    for (final int shift : new int[] {60, 61, 62}) {
      final byte[] damaged = changed(stored, bytes -> bytes[3] = (byte) shift);
      final var storeValue = store(damaged);
      final TemporalAggregateParts.Builder folded = parts.builder();
      assertEquals("Temporal aggregate endpoint outside the domain",
          assertThrows(IllegalStateException.class, () -> folded.merge(storeValue, 1)).getMessage(), "shift " + shift);
      if (shift > 60) {
        // The base itself is beyond the domain: every read of the header refuses it.
        for (final long point : new long[] {0, 4, 1L << 61, (1L << 62) - 1}) {
          assertThrows(IllegalStateException.class, () -> point(parts, point, damaged));
          final Lending lending = lending(damaged);
          assertThrows(IllegalStateException.class, () -> parts.point(lending, new long[] {1}, point, null, 1, 0, 0));
        }
      }
    }
    // A shift above the height of the domain leaves the coordinate 0 alone, and these start at 10.
    final TemporalAggregateParts narrow = parts(8, List.of(ALL));
    for (final Fixed fixed : List.of(treeFixed(), candidateFixed())) {
      for (final int shift : new int[] {9, 62, 63}) {
        refusedHeader(changed(fixed.stored(), bytes -> bytes[3] = (byte) shift));
        final var storeValue = store(changed(fixed.stored(), bytes -> bytes[3] = (byte) shift));
        final TemporalAggregateParts.Builder folded = narrow.builder();
        assertThrows(IllegalStateException.class, () -> folded.merge(storeValue, 1));
      }
    }
  }

  /** What one reader makes of a part at some coordinates, or null where it refuses the part. */
  private static long @Nullable [] meaning(final TemporalAggregateParts parts, final List<Lane> lanes,
      final long[] points, final TemporalAggregateParts.Store store, final boolean extrema) {
    final long[] meaning = new long[points.length * (1 + 5 * lanes.size())];
    int at = 0;
    try {
      for (final long point : points) {
        final AggregateSummary answer = extrema
            ? parts.point(store, new long[] {1}, point)
            : parts.point(store, new long[] {1}, point, null, TemporalAggregateParts.ALL_LANES,
                TemporalAggregateParts.ALL_LANES, 0);
        meaning[at++] = answer.count();
        for (int lane = 0; lane < lanes.size(); lane++) {
          meaning[at++] = answer.present(lane);
          final BigInteger sum = answer.sum(lane);
          meaning[at++] = sum.longValue();
          meaning[at++] = sum.shiftRight(64).longValue();
          final boolean present = extrema && lanes.get(lane).extrema() && answer.present(lane) > 0;
          meaning[at++] = present
              ? answer.min(lane)
              : 0;
          meaning[at++] = present
              ? answer.max(lane)
              : 0;
        }
      }
    } catch (final IllegalStateException | ArithmeticException _) {
      return null;
    }
    return meaning;
  }

  /**
   * The record counts, present values and sums of two meanings are the same; the extrema are left
   * out.
   */
  private static void assertSameTotals(final long[] expected, final long[] actual, final int row, final String where) {
    for (int at = 0; at < expected.length; at++) {
      final int field = at % row;
      if (field == 0 || (field - 1) % 5 < 3) {
        assertEquals(expected[at], actual[at], where + ", number " + at);
      }
    }
  }

  /**
   * A changed byte before the packed region that no reader refuses gives the part another meaning.
   * Every reader then reads the same one: the totals taken from the chunk where it lies, the answer
   * through an open part, and the checkpoint that a fold makes of the damaged part.
   */
  @Test
  @Verifies("FMT-604")
  void aChangedByteBeforeThePackedRegionMeansTheSameToEveryReader() {
    final List<Lane> counted = List.of(new Lane(false, false));
    // One record in [4, 5) of a domain of 2^62: a shift of 62 would bring both endpoints back into it.
    final TemporalAggregateParts.Builder wide = parts(62, counted).builder();
    wide.add(4, 5, new long[1], 1, 1);
    final TemporalAggregateParts.Builder spread = parts(62, counted).builder();
    spread.add(4, 5, new long[1], 1, 1);
    spread.add(1L << 40, 3L << 40, new long[1], 1, 1);
    final TemporalAggregateParts.Builder shifted = parts(14, List.of(ALL)).builder();
    shifted.add(64, 4096, new long[] {7}, 1, 1);
    shifted.add(1024, 16384, new long[] {-9}, 1, 1);
    final Object[][] cases = {{8, List.of(ALL), treeFixed(), new long[] {0, 9, 10, 11, 12, 19, 20, 39, 40, 255}},
        {8, List.of(ALL), candidateFixed(), new long[] {0, 9, 10, 11, 12, 19, 20, 39, 40, 255}},
        {62, counted, new Fixed(wide.encode(true), 3 + 4, 4),
            new long[] {0, 3, 4, 5, 1L << 40, 1L << 61, (1L << 62) - 1}},
        {62, counted, new Fixed(spread.encode(true), 3 + 4, 4),
            new long[] {0, 3, 4, 5, 1L << 40, (3L << 40) - 1, 3L << 40, 1L << 61, (1L << 62) - 1}},
        {14, List.of(ALL), new Fixed(shifted.encode(true), 3 + 9, 11),
            new long[] {0, 63, 64, 1023, 1024, 4095, 4096, 16383}}};
    for (final Object[] one : cases) {
      @SuppressWarnings("unchecked")
      final List<Lane> lanes = (List<Lane>) one[1];
      final TemporalAggregateParts parts = parts((int) one[0], lanes);
      final Fixed fixed = (Fixed) one[2];
      final long[] points = (long[]) one[3];
      final int totals = 1 + 5 * lanes.size();
      int same = 0;
      for (int at = 0; at < fixed.behind(fixed.numbers() - 1); at++) {
        for (int value = 0; value < 256; value++) {
          if (value == (fixed.stored()[at] & 255)) {
            continue;
          }
          final int index = at;
          final int changedTo = value;
          final byte[] damaged = changed(fixed.stored(), bytes -> bytes[index] = (byte) changedTo);
          final String where = "byte " + at + " changed to " + value;
          final long[] inPlace = meaning(parts, lanes, points, lending(damaged), false);
          final long[] fromArray = meaning(parts, lanes, points, store(damaged), false);
          final long[] open = meaning(parts, lanes, points, store(damaged), true);
          assertArrayEquals(fromArray, inPlace, where);
          long[] folded = null;
          try {
            final TemporalAggregateParts.Builder builder = parts.builder();
            builder.merge(store(damaged), 1);
            folded = meaning(parts, lanes, points, store(builder.encode(true)), true);
          } catch (final IllegalStateException | ArithmeticException _) {
            // Refused by the fold, which reads every number.
          }
          if (open != null && inPlace != null) {
            assertSameTotals(inPlace, open, totals, where + ": the open part against the chunk");
          }
          if (folded != null && open != null) {
            assertArrayEquals(open, folded, where + ": the fold against the open part");
            same++;
          }
          if (folded != null && inPlace != null) {
            assertSameTotals(inPlace, folded, totals, where + ": the fold against the chunk");
          }
        }
      }
      assertTrue(same > 0, "no changed byte was read by a fold and by a point read");
    }
  }

  @Test
  @Verifies("FMT-604")
  void combinedTotalsBelowZeroAreRefused() {
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    final TemporalAggregateParts.Builder removal = parts.builder();
    removal.add(10, 20, new long[] {7}, 1, -1);
    final byte[] negative = removal.encode(false);
    assertThrows(IllegalStateException.class, () -> point(parts, 15, negative));
    assertThrows(IllegalStateException.class, () -> {
      final TemporalAggregateParts.Builder folded = parts.builder();
      folded.merge(store(negative), 1);
      folded.encode(true);
    });
    final TemporalAggregatePartImage frequency = new TemporalAggregatePartImage(8, List.of(ALL));
    frequency.endpoints.add(0L);
    frequency.counts.add(1L);
    frequency.missing.getFirst().add(0L);
    frequency.sums.getFirst().add(BigInteger.ZERO);
    frequency.nodes.add(new Node(1, -1, -1, List.of(List.of(new Entry(4, -1), new Entry(6, 1)))));
    refused(frequency.encode());
  }
}
