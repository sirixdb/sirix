/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.index.projection.IntegerLaneModel.Column;
import io.sirix.index.projection.IntegerLaneModel.Store;
import io.sirix.index.projection.ProjectionIndexScan.ColumnPredicate;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.EncodedRowGroup;
import io.sirix.index.projection.ProjectionIndexRowGroupCodec.Cursor;
import io.sirix.node.SegmentAccess;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.List;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.IntToLongFunction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The bytes of each form of the integer lane, the limits between them and what a reader refuses.
 */
@Verifies("FMT-240")
final class ProjectionIntegerFormsTest {

  private static final int FULL = ProjectionIndexRowGroupPage.MAX_ROWS;
  private static final int SELECTOR = 8;

  private static long[] cells(final int rows, final IntToLongFunction cell) {
    final long[] values = new long[rows];
    Arrays.setAll(values, cell);
    return values;
  }

  private static int selector(final long... values) {
    return Column.of(values).lane()[SELECTOR] & 0xFF;
  }

  private static long[] decode(final byte[] lane, final int rows) {
    final long[] heap = ProjectionIndexRowGroupCodec.decodeForBitPackedColumn(new Cursor(lane, 0), rows);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment slab = arena.allocate(8L * rows + 16, 8);
      final Cursor cursor = new Cursor(lane, 0);
      ProjectionIndexRowGroupCodec.decodeForBitPackedColumnInto(cursor, rows, slab, 8);
      assertEquals(lane.length, cursor.position(), "the decoder stops behind the lane");
      for (int row = 0; row < rows; row++) {
        assertEquals(heap[row], SegmentAccess.getLong(slab, 8 + 8L * row), "row " + row);
      }
      assertEquals(0, SegmentAccess.getLong(slab, 0), "nothing before the lane");
      assertEquals(0, SegmentAccess.getLong(slab, 8 + 8L * rows), "nothing behind it");
    }
    return heap;
  }

  private static void assertRefused(final byte[] lane, final int rows, final String what) {
    final var cursorValue = new Cursor(lane, 0);
    assertThrows(IllegalStateException.class,
        () -> ProjectionIndexRowGroupCodec.decodeForBitPackedColumn(cursorValue, rows), what);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment slab = arena.allocate(8L * rows, 8);
      final var cursorValue2 = new Cursor(lane, 0);
      assertThrows(IllegalStateException.class,
          () -> ProjectionIndexRowGroupCodec.decodeForBitPackedColumnInto(cursorValue2, rows, slab, 0), what);
      assertEquals(-1L, slab.mismatch(arena.allocate(8L * rows, 8)), what + ": no cell is delivered first");
    }
  }

  // ==================== frozen bytes ====================

  @Test
  void frozenPlainLane() {
    assertArrayEquals(HexFormat.of().parseHex("0500000000000000" + "02" + "24"), Column.of(5, 6, 7, 5).lane());
  }

  @Test
  void frozenDivisorLane() {
    // 2024-01-01 plus 0, 1, 2, 3, 0, 1, ... days: base, selector, 86400, two bits, eight codes.
    final Column days = new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP,
        cells(64, row -> 1_704_067_200L + 86_400L * (row & 3)), null);
    final byte[] expected =
        HexFormat.of()
                 .parseHex("8000926500000000" + "42" + "8051010000000000" + "02" + "e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4e4");
    assertArrayEquals(expected, days.lane());
    assertArrayEquals(days.values(), decode(expected, 64));
  }

  @Test
  void frozenDictionaryLane() {
    final long[] codes = {200, 404, 503};
    final long[] values = cells(256, row -> codes[row % 3] * 1_000_003L + row % 3);
    final byte[] lane = Column.of(values).lane();
    assertEquals("58c4eb0b00000000" + "43" + "02" + "bd91141800000000" + "a731fb1d00000000" + "24499224",
        HexFormat.of().formatHex(lane, 0, 30));
    assertEquals(9 + 1 + 16 + 64, lane.length);
    assertArrayEquals(values, decode(lane, 256));
  }

  // ==================== selection on both sides of each limit ====================

  @Test
  void divisorOneKeepsThePlainForm() {
    assertEquals(20, selector(cells(FULL, row -> row * 1_000L + row % 7 + row % 2)));
    assertEquals(IntegerLaneModel.DIVISOR, selector(cells(FULL, row -> row * 1_000L)));
  }

  @Test
  void divisorTwoIsTakenWhereItSavesATenth() {
    // One bit of nine saves more than a tenth of a full row group, one of twelve does not.
    assertEquals(IntegerLaneModel.DIVISOR, selector(cells(FULL, row -> 2L * (row % 257) % 510)));
    assertEquals(12, selector(cells(FULL, row -> 2L * (row * 2 + row % 2))));
  }

  @Test
  void divisorCodesHaveAtMostTwentyEightBits() {
    final long widest = (1L << 28) - 1;
    for (final long top : new long[] {widest, widest + 1}) {
      final long[] values = cells(FULL, row -> 3_600L * (row == 1
          ? 0
          : top - row * 99_991L));
      assertEquals(top == widest
          ? IntegerLaneModel.DIVISOR
          : 40, selector(values), "largest code " + top);
    }
  }

  @Test
  void dictionariesHaveAtMostTwoHundredFiftySixEntries() {
    final IntToLongFunction scattered = row -> (row * 0x9E3779B97F4A7C15L >>> 9) | 1L;
    assertEquals(IntegerLaneModel.DICTIONARY, selector(cells(FULL, row -> scattered.applyAsLong(row % 256))));
    assertEquals(55, selector(cells(FULL, row -> scattered.applyAsLong(row % 257))));
  }

  @Test
  void lanesOfSixtyFourBitsKeepThePlainForm() {
    assertEquals(IntegerLaneModel.DICTIONARY, selector(cells(FULL, row -> row % 3 == 2
        ? (1L << 56) - 1
        : row % 3)));
    assertEquals(64, selector(cells(FULL, row -> row % 2 == 0
        ? 0
        : 1L << 56)));
    assertEquals(64, selector(cells(FULL, row -> row % 2 == 0
        ? Long.MIN_VALUE
        : Long.MAX_VALUE)));
  }

  @Test
  void anEmptyRowGroupHasNoCells() {
    final Column empty = Column.of();
    final byte[] body = empty.body();
    assertEquals(7, body.length, "segment header and flags, no lane");
    final Store store = Store.of(List.of(empty.encoded(), Column.of(5, 125, 245).encoded()));
    final ColumnPredicate[] all = {};
    assertEquals(3, ProjectionColumnSegmentFoldScan.conjunctiveCount(store.columns(), all, store.fetcher()));
    final long[] result = {0, 0, Long.MAX_VALUE, Long.MIN_VALUE};
    ProjectionColumnSegmentFoldScan.conjunctiveAggregateNumeric(store.columns(), all, 0, result, store.fetcher());
    assertArrayEquals(new long[] {3, 375, 5, 245}, result);
  }

  @Test
  void constantsKeepThePlainForm() {
    assertEquals(0, selector(cells(FULL, row -> 86_400L)));
    assertEquals(0, selector(Long.MIN_VALUE));
  }

  @Test
  void aTieGoesToTheDivisor() {
    // 64 rows, one bit each: divisor 9 + 8 + 1 + 8 bytes, dictionary of two 9 + 1 + 8 + 8.
    final long[] values = cells(64, row -> (row & 1) * 0xF0_0000_0000L);
    assertEquals(IntegerLaneModel.divisor(values).length, IntegerLaneModel.dictionary(values).length);
    assertEquals(IntegerLaneModel.DIVISOR, selector(values));
  }

  @Test
  void fewerThanSixtyFourRowsKeepThePlainForm() {
    for (final int distinct : new int[] {2, 13}) {
      final IntToLongFunction days = row -> 86_400L * (row % distinct);
      final IntToLongFunction codes = row -> 1L << 3 * (row % distinct);
      assertEquals(IntegerLaneModel.DIVISOR, selector(cells(64, days)));
      assertEquals(64 - Long.numberOfLeadingZeros(86_400L * (distinct - 1)), selector(cells(63, days)));
      assertEquals(distinct == 2
          ? IntegerLaneModel.DIVISOR
          : IntegerLaneModel.DICTIONARY, selector(cells(64, codes)));
      assertEquals(3 * (distinct - 1), selector(cells(63, codes)));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {64, 67, 68, 1_020, 1_023})
  void anEntryStandsForAtLeastFourRows(final int rows) {
    final IntToLongFunction scattered = row -> row * 0x9E3779B97F4A7C15L >>> 8 | 1L;
    final int most = rows / 4;
    assertEquals(IntegerLaneModel.DICTIONARY, selector(cells(rows, row -> scattered.applyAsLong(row % most))));
    assertEquals(56, selector(cells(rows, row -> scattered.applyAsLong(row % (most + 1)))));
  }

  @Test
  void theNewFormHasToSaveATenthOfTheSegment() {
    boolean taken = false;
    boolean kept = false;
    for (int unit = 2; unit <= 40; unit++) {
      final long divisor = unit;
      final long step = 63 * divisor;
      final long[] values = cells(64, row -> step * row + divisor * (row & 1));
      final int plain = IntegerLaneModel.LANE_OFFSET + IntegerLaneModel.plain(values).length;
      final int shorter = IntegerLaneModel.LANE_OFFSET + IntegerLaneModel.divisor(values).length;
      final boolean worth = 10 * shorter <= 9 * plain;
      assertEquals(worth
          ? shorter
          : plain, Column.of(values).body().length, "divisor " + divisor);
      taken |= worth;
      kept |= !worth && shorter < plain;
    }
    assertTrue(taken && kept, "the divisors cover both sides of the rule");
  }

  @Test
  void exactlyATenthIsEnough() {
    // Plain: 24 + 9 + 207 = 240 bytes with 66 rows of 25 bits; 24 + 18 + 174 = 216 with 21 bits.
    final long[] exact = cells(66, row -> 9L * (row == 0
        ? 0
        : 2_000_000 + row));
    assertEquals(240, IntegerLaneModel.LANE_OFFSET + IntegerLaneModel.plain(exact).length);
    assertEquals(216, Column.of(exact).body().length);
    // A quotient of 22 bits takes 224 bytes.
    final long[] less = cells(66, row -> 9L * (row == 0
        ? 0
        : 2_100_000 + row));
    assertEquals(240, Column.of(less).body().length);
  }

  @Test
  void exactlyATenthIsEnoughForADictionary() {
    // Plain: 24 + 9 + 157 = 190 bytes with 66 rows of 19 bits; 24 + 10 + 13 * 8 + 33 = 171.
    final long[] exact = cells(66, row -> row % 14 == 0
        ? 0
        : (1L << 18) + row % 14);
    assertEquals(190, IntegerLaneModel.LANE_OFFSET + IntegerLaneModel.plain(exact).length);
    assertEquals(171, Column.of(exact).body().length);
    // One entry more takes 179 bytes.
    final long[] less = cells(66, row -> row % 15 == 0
        ? 0
        : (1L << 18) + row % 15);
    assertEquals(190, Column.of(less).body().length);
  }

  /**
   * The rule of choice next to every one of its limits: 2 to 20 distinct values with and without a
   * divisor, in plain lanes of 2 to 30 bits, for each number of rows from 60 to 100.
   */
  @Test
  void theWrittenLaneIsTheOneTheRuleNames() {
    final Set<Integer> written = new HashSet<>();
    for (int rows = 60; rows <= 100; rows++) {
      for (final long divisor : new long[] {1, 5, 1_000}) {
        for (int distinct = 2; distinct <= 20; distinct++) {
          for (int bits = 1; bits <= 20; bits++) {
            final int values = distinct;
            final long step = Math.max(1, (1L << bits) / distinct);
            // The last value is one further, so that the steps are no divisor.
            final long[] cells = cells(rows, row -> divisor * (step * (row % values) + row % values / (values - 1)));
            final byte[] lane = Column.of(cells).lane();
            assertArrayEquals(IntegerLaneModel.lane(cells, IntegerLaneModel.LANE_OFFSET), lane,
                rows + " rows, " + distinct + " values, " + bits + " bits, divisor " + divisor);
            written.add(Math.max(IntegerLaneModel.DIVISOR - 1, lane[8]));
          }
        }
      }
    }
    assertEquals(Set.of(65, IntegerLaneModel.DIVISOR, IntegerLaneModel.DICTIONARY), written);
  }

  /** A lane decodes to its cells in an array and in a segment, whatever its form and width. */
  @Test
  void everyPlainLaneDecodesIntoAnArrayAndASegment() {
    for (int width = 0; width <= 64; width = width == 56
        ? 64
        : width + 1) {
      final long widest = width == 0
          ? 0
          : -1L >>> 64 - width;
      final long[] cells = cells(100, row -> (row == 1
          ? widest
          : row * 0x9E3779B97F4A7C15L & widest) - 77);
      final byte[] lane = IntegerLaneModel.plain(cells);
      assertEquals(width, lane[8]);
      assertArrayEquals(cells, decode(lane, 100), "width " + width);
    }
  }

  /**
   * Cells whose search starts at the same place, the first or the last of the writer's 512: every
   * entry is then in the way of the next one.
   */
  @ParameterizedTest
  @ValueSource(longs = {0, 511})
  void cellsThatMeetInTheWritersTableKeepTheirEntries(final long start) {
    final long[] meeting = new SplittableRandom(511).longs(0, 1L << 50)
                                                    .filter(cell -> cell * 0x9E3779B97F4A7C15L >>> 55 == start)
                                                    .distinct()
                                                    .limit(257)
                                                    .toArray();
    final long[] taken = cells(FULL, row -> meeting[row * 7 % 256]);
    assertArrayEquals(IntegerLaneModel.dictionary(taken), Column.of(taken).lane());
    final long[] tooMany = cells(FULL, row -> meeting[row * 7 % 257]);
    assertArrayEquals(IntegerLaneModel.plain(tooMany), Column.of(tooMany).lane());
  }

  @Test
  void decodersStopBehindTheLane() {
    final int rows = 70;
    for (final byte[] lane : new byte[][] {IntegerLaneModel.divisor(cells(rows, row -> 700L * (row % 9))),
        IntegerLaneModel.dictionary(cells(rows, row -> 1L << row % 9))}) {
      final byte[] followed = Arrays.copyOf(lane, lane.length + 1);
      followed[lane.length] = 0x5A;
      final Cursor heap = new Cursor(followed, 0);
      ProjectionIndexRowGroupCodec.decodeForBitPackedColumnInto(heap, rows, new long[rows]);
      assertEquals(0x5A, heap.readByte());
      try (Arena arena = Arena.ofConfined()) {
        final Cursor slab = new Cursor(followed, 0);
        ProjectionIndexRowGroupCodec.decodeForBitPackedColumnInto(slab, rows, arena.allocate(8L * rows, 8), 0);
        assertEquals(0x5A, slab.readByte());
      }
    }
  }

  @Test
  void rowsWithoutAValueCountAsTheirStoredCell() {
    final boolean[] present = new boolean[FULL];
    for (int row = 0; row < FULL; row++) {
      present[row] = row % 5 != 0;
    }
    final Column column = new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP,
        cells(FULL, row -> 1_704_067_200L + 86_400L * (row % 31)), present);
    assertEquals(IntegerLaneModel.LANE_OFFSET + 128, column.laneOffset());
    assertArrayEquals(IntegerLaneModel.lane(column.cells(), column.laneOffset()), column.lane());
    assertArrayEquals(column.cells(), decode(column.lane(), FULL));
  }

  @Test
  void everyIntegerKindTakesTheForms() {
    for (final byte kind : new byte[] {ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG,
        ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP, ProjectionIndexRowGroupPage.COLUMN_KIND_DATE}) {
      final Column column = new Column(kind, cells(FULL, row -> 700L * (row % 90)), null);
      assertEquals(IntegerLaneModel.DIVISOR, column.lane()[SELECTOR], "kind " + kind);
    }
  }

  @Test
  void realTimesOfDayKeepThePlainForm() {
    final Column created = new Column(ProjectionIndexRowGroupPage.COLUMN_KIND_TIMESTAMP,
        cells(FULL, row -> 1_704_067_200L + 37L * row + row * 7_919L % 31), null);
    assertEquals(16, created.lane()[SELECTOR]);
  }

  // ==================== refusals ====================

  private static byte[] divisorLane() {
    return IntegerLaneModel.divisor(cells(100, row -> 60L * (row % 50)));
  }

  private static byte[] dictionaryLane() {
    return IntegerLaneModel.dictionary(cells(100, row -> 1L << 3 * (row % 10)));
  }

  @ParameterizedTest
  @ValueSource(ints = {57, 60, 63, 68, 100, 255})
  void unassignedSelectorsAreRefused(final int selector) {
    final byte[] lane = Arrays.copyOf(divisorLane(), 2_000);
    lane[SELECTOR] = (byte) selector;
    assertRefused(lane, 100, "selector " + selector);
  }

  @ParameterizedTest
  @ValueSource(longs = {0, 1, -1, Long.MIN_VALUE})
  void divisorsBelowTwoAreRefused(final long divisor) {
    final byte[] lane = divisorLane();
    for (int i = 0; i < 8; i++) {
      lane[9 + i] = (byte) (divisor >>> 8 * i);
    }
    assertRefused(lane, 100, "divisor " + divisor);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 29, 56, 64, 128, 255})
  void divisorCodeWidthsOutsideTheLimitsAreRefused(final int width) {
    final byte[] lane = Arrays.copyOf(divisorLane(), 2_000);
    lane[17] = (byte) width;
    assertRefused(lane, 100, "width " + width);
  }

  @Test
  void divisorCodesOfTwentyEightBitsAreRead() {
    final long widest = (1L << 28) - 1;
    final long[] values = cells(FULL, row -> 5L * (row == 0
        ? 0
        : widest - row * 99_991L));
    assertEquals(28, IntegerLaneModel.divisor(values)[17]);
    assertArrayEquals(values, decode(IntegerLaneModel.divisor(values), FULL));
  }

  @Test
  void aDictionaryOfOneEntryIsRefused() {
    final byte[] lane = dictionaryLane();
    lane[9] = 0;
    assertRefused(lane, 100, "count 1");
  }

  @Test
  void entriesOutOfOrderAreRefused() {
    for (int entry = 1; entry < 10; entry++) {
      final byte[] equal = dictionaryLane();
      System.arraycopy(equal, entry == 1
          ? 0
          : 10 + 8 * (entry - 2), equal, 10 + 8 * (entry - 1), 8);
      assertRefused(equal, 100, "entry " + entry + " equals its predecessor");
      final byte[] lower = dictionaryLane();
      Arrays.fill(lower, 10 + 8 * (entry - 1), 18 + 8 * (entry - 1), (byte) 0xFF);
      assertRefused(lower, 100, "entry " + entry + " is -1");
    }
  }

  @Test
  void truncatedLanesAreRefused() {
    for (final byte[] lane : new byte[][] {IntegerLaneModel.plain(cells(100, row -> row)), divisorLane(),
        dictionaryLane()}) {
      for (int length = 9; length < lane.length; length++) {
        assertRefused(Arrays.copyOf(lane, length), 100, "selector " + lane[SELECTOR] + ", length " + length);
      }
    }
  }

  @Test
  void aCodeBehindTheLastEntryNeverDeliversAnotherSegmentsValue() {
    // First a dictionary of 256 marked entries, so a table shared between reads holds them.
    final long[] marked = cells(FULL, row -> 7_000_000_000L + 1_000_003L * (row % 256));
    assertArrayEquals(marked, decode(IntegerLaneModel.dictionary(marked), FULL));
    final byte[] lane = IntegerLaneModel.dictionary(cells(64, row -> 1_000L * (row % 5)));
    Arrays.fill(lane, lane.length - 24, lane.length, (byte) 0xFF);
    for (final long value : decode(lane, 64)) {
      assertTrue(value >= 0 && value <= 4_000, "code 7 of 5 entries gave " + value);
    }
  }

  @Test
  void theDescriptorRefusesEveryFlippedBit() {
    for (final long[] values : new long[][] {cells(64, row -> 86_400L * (row % 9)),
        cells(64, row -> 1L << 2 * (row % 20))}) {
      final EncodedRowGroup encoded = Column.of(values).encoded();
      final byte[] body = IntegerLaneModel.bodyOf(encoded);
      assertNotNull(ProjectionIndexColumnSegmentCodec.decodeBodySlice(encoded.descriptor(), body, 0));
      for (int bit = 0; bit < body.length * 8; bit++) {
        final byte[] damaged = body.clone();
        damaged[bit >>> 3] ^= (byte) (1 << (bit & 7));
        final var descriptorValue = encoded.descriptor();
        assertThrows(IllegalStateException.class,
            () -> ProjectionIndexColumnSegmentCodec.decodeBodySlice(descriptorValue, damaged, 0), "bit " + bit);
      }
    }
  }
}
