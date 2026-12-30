package io.sirix.index.aggregate;

import io.sirix.index.aggregate.TemporalAggregatePartImage.Candidate;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Change;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Entry;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Lane;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Node;
import io.sirix.index.changelog.TemporalAggregateCatchUpBudget.Budget;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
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

  /** One record [10, 20) with the value 7 in a lane with a sum and extrema. */
  private static final String TREE =
      "01 08 01 02 05 00 01 03 05 01 00 00 00 03 00 00 07 08 01 00 0e 00 00 e8034094e9ec803c601f08";
  /** The value 5 of the interval [10, 20) replaced by 9, in a lane with extrema only. */
  private static final String CANDIDATES = "02 08 01 02 02 01 03 05 00 00 00 00 03 0a a82801";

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
    assertArrayEquals(new byte[] {1, 49, 2, 0, 0}, builder.encode(true));
    assertEquals(0, point(parts, 5, new byte[] {1, 49, 2, 0, 0}).count());
    final TemporalAggregateParts.Builder folded = parts.builder();
    folded.merge(store(new byte[] {1, 49, 2, 0, 0}), 1);
    assertArrayEquals(new byte[] {1, 49, 2, 0, 0}, folded.encode(true));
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
  }

  static void assertAnswer(final AggregateSummary answer, final List<Change> live, final List<Lane> lanes,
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
      if (lanes.get(lane).extrema()) {
        assertEquals(values.stream().min(Long::compare).orElse(Long.MAX_VALUE), answer.min(lane));
        assertEquals(values.stream().max(Long::compare).orElse(Long.MIN_VALUE), answer.max(lane));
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
    // 17 bytes of header and descriptors, 36 bits of node row, then the table up to byte 2^31 - 1.
    final long table = (long) Integer.MAX_VALUE * 8 - 17 * 8 - 36;
    assertEquals(0, point(parts(8, List.of(ALL)), 15, firstChunk(table)).count());
    refused(firstChunk(table + 1));
  }

  private static byte[] firstChunk(final long vectorBits) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(hex("0108010001"));
    TemporalAggregatePartImage.unsigned(out, BigInteger.valueOf(vectorBits));
    out.writeBytes(hex("0001" + "00" + "0000" + "0000"));
    assertEquals(17, out.size());
    return Arrays.copyOf(out.toByteArray(), 2048);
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
        refused(changed(stored, bytes -> bytes[0] = (byte) kind));
      }
      refused(changed(stored, bytes -> bytes[1] = 9));
      refused(changed(stored, bytes -> bytes[2] = 2));
      refused(changed(stored, bytes -> bytes[2] = 0));
    }
    // The first bytes of the eight-byte form: the magic TAP1 or TAD1, then the height.
    refused(hex("54415031 00000008" + "00".repeat(56)));
    refused(hex("54414431 00000008" + "00".repeat(56)));
  }

  @Test
  @Verifies("FMT-604")
  void everyTruncationAndExtensionIsRefused() {
    for (final byte[] stored : List.of(treeImage().encode(), candidateImage().encode())) {
      for (int length = 0; length < stored.length; length++) {
        refused(Arrays.copyOf(stored, length));
      }
      refused(Arrays.copyOf(stored, stored.length + 1));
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
  void numbersAndWidthsOutsideTheirLimitsAreRefused() {
    // kind, height, lanes, endpoints, nodes: then the damaged field.
    refused(hex("0108018200"));
    // 2^31 - 1 endpoints of no bit each, which the header can say in a few bytes, and one more.
    final String endpoints = "00" + "000000" + "0002" + "0002" + "000000";
    assertEquals(1, point(parts(8, List.of(ALL)), 15, hex("010801" + "ffffffff07" + endpoints)).count());
    refused(hex("010801" + "8080808008" + endpoints));
    refused(hex("01080180808080808080808002"));
    refused(hex("010801018000"));
    final String head = "0108010100";
    refused(hex(head + "3f0000" + "0000" + "0000" + "000000"));
    refused(hex(head + "004000" + "0000" + "0000" + "000000" + "00".repeat(8)));
    refused(hex(head + "000000" + "4100" + "0000" + "000000" + "00".repeat(9)));
    refused(hex(head + "000000" + "0000" + "4100" + "000000" + "00".repeat(9)));
    refused(hex(head + "000000" + "0000" + "0000" + "810000" + "00".repeat(17)));
    final String nodes = "010801000100";
    refused(hex(nodes + "4001" + "00" + "0000" + "0000" + "00".repeat(9)));
    refused(hex(nodes + "0001" + "20" + "0000" + "0000" + "00".repeat(5)));
    refused(hex(nodes + "0001" + "00" + "4100" + "0000" + "00".repeat(1)));
    refused(hex(nodes + "0001" + "00" + "0000" + "4100" + "00".repeat(1)));
    // The same bytes inside the limits are parts.
    final TemporalAggregateParts parts = parts(8, List.of(ALL));
    assertEquals(0, point(parts, 15, hex(head + "000000" + "0000" + "0000" + "000000")).count());
    assertEquals(0, point(parts, 15, hex(nodes + "0001" + "00" + "0000" + "0000" + "00")).count());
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
    final String vector = "010801000108" + "0001" + "01" + "0800" + "0000";
    assertEquals(0, point(parts(8, List.of(ALL)), 15, hex(vector + "4000")).count());
    refused(hex(vector + "4400"));
    // A table without a bit per entry can hold one entry only: 2^31 - 1 would be a silent loop.
    refused(hex("010801000100" + "0001" + "1f" + "000e" + "0000" + "fcffffff01"));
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
