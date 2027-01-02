/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.TimeBounds;
import io.sirix.page.row.TimestampText;
import io.sirix.page.row.ValueClass;
import io.sirix.query.scan.SirixVectorizedExecutor.CompiledPredicate;
import io.sirix.settings.Constants;

import it.unimi.dsi.fastutil.bytes.ByteArrays;
import it.unimi.dsi.fastutil.longs.LongArrays;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.util.Arrays;

/**
 * Evaluates a predicate over the rows of a page (FMT-279, rules 4 to 6), for one worker. A leaf
 * becomes a bitmap with a bit for each row of a group: a comparison of numbers and times is a range
 * of codes, a text is compared once for each entry of the dictionary, and a field that the group does
 * not have, or that is null, answers by {@link WhereRules} for all rows at once. AND, OR and NOT work
 * on the bitmaps, which is what the evaluator does for one record. A group with a value of another
 * type is left to that evaluator: whether the query has an error depends on the conditions in front
 * of it (QRY-208).
 *
 * <p>
 * A page answers with {@link #count} for the rows of its lanes and with {@link #scan} for the
 * records that are left.
 */
final class RowPredicate {

  private static final long[][] NONE = {};
  private static final int WORDS = Constants.NDP_NODE_COUNT >>> 6;
  private static final int SCALES = DoubleRegion.MAX_DECIMAL_SCALE + 1;
  /** The classes of times are among the first few; a leaf keeps two bounds for each. */
  private static final int CLASSES = 16;

  private static final long SMALLEST_DOUBLE = totalOrder(Double.doubleToRawLongBits(Double.NEGATIVE_INFINITY));

  /** A comparison with a literal that grows with the number. */
  @FunctionalInterface
  private interface Order {
    int compare(long number);
  }

  private final CompiledPredicate predicate;
  private final RowFieldScan scan;
  // The rest is made at the first page of rows, as in the scan; bitmaps has a bitmap for each node then.
  private RowLanes lanes;
  private long[][] bitmaps = NONE;
  // For each leaf the texts of a dictionary that satisfy it, and which dictionary that is, 0 for none
  // on this page yet.
  private long[][] satisfying = NONE;
  private long[] dictionaries = LongArrays.EMPTY_ARRAY;
  private long testedTexts;
  // Whether a leaf met a value of the group for which its condition is an error, or decided elsewhere.
  private boolean undecided;
  private long[] numbers = LongArrays.EMPTY_ARRAY;
  private byte[] text = ByteArrays.EMPTY_ARRAY;
  private final int[] scale = new int[1];

  // For each leaf that compares with a number: the range of whole numbers, and of doubles in their
  // total order.
  private long[] low = LongArrays.EMPTY_ARRAY;
  private long[] high = LongArrays.EMPTY_ARRAY;
  private long[] lowDouble = LongArrays.EMPTY_ARRAY;
  private long[] highDouble = LongArrays.EMPTY_ARRAY;
  // The same for decimals of each scale, and the bounds of a text for each class of times; made when
  // they are needed.
  private long[][] decimalBounds = NONE;
  private long[] texts = LongArrays.EMPTY_ARRAY;
  private long[][] timeBounds = NONE;

  private RowPredicate(final CompiledPredicate predicate, final long pathNodeKey) {
    this.predicate = predicate;
    this.scan = RowFieldScan.ofFields(predicate.fieldNameKeys, pathNodeKey);
  }

  private void makeRoom() {
    final int nodes = predicate.ops.length;
    lanes = scan.lanes();
    text = new byte[TimestampText.MAX_LENGTH];
    bitmaps = new long[nodes][WORDS];
    satisfying = new long[nodes][];
    dictionaries = new long[nodes];
    low = new long[nodes];
    high = new long[nodes];
    lowDouble = new long[nodes];
    highDouble = new long[nodes];
    decimalBounds = new long[nodes][];
    timeBounds = new long[nodes][];
    for (int node = 0; node < nodes; node++) {
      prepare(node);
    }
  }

  /**
   * @return null if the predicate asks for the elements of an array, which no lane has, or compares
   *         with half of a surrogate pair, which has no bytes that a stored text could be compared with
   */
  static @Nullable RowPredicate of(final CompiledPredicate predicate, final long pathNodeKey) {
    if (predicate.hasArrayContains) {
      return null;
    }
    for (int node = 0; node < predicate.ops.length; node++) {
      if (SirixVectorizedExecutor.hasLossyStringLiteral(predicate, node)) {
        return null;
      }
    }
    return new RowPredicate(predicate, pathNodeKey);
  }

  // ==================== BOUNDS ====================

  private void prepare(final int node) {
    switch (predicate.ops[node]) {
      case CompiledPredicate.OP_NUM_CMP -> {
        final long literal = predicate.longLit[node];
        range(node, number -> Long.compare(number, literal), low, high, node);
        doubleRange(node, literal);
      }
      case CompiledPredicate.OP_FP_CMP -> {
        final double literal = predicate.dblLit[node];
        range(node, number -> Double.compare((double) number, literal), low, high, node);
        doubleRange(node, literal);
      }
      case CompiledPredicate.OP_DEC_CMP -> {
        final long literal = predicate.decLongLit[node];
        low[node] = switch (predicate.decLongArm[node]) {
          case CompiledPredicate.DEC_ARM_GE, CompiledPredicate.DEC_ARM_EQ, CompiledPredicate.DEC_ARM_NE -> literal;
          case CompiledPredicate.DEC_ARM_TRUE, CompiledPredicate.DEC_ARM_LE -> Long.MIN_VALUE;
          default -> 1;
        };
        high[node] = switch (predicate.decLongArm[node]) {
          case CompiledPredicate.DEC_ARM_LE, CompiledPredicate.DEC_ARM_EQ, CompiledPredicate.DEC_ARM_NE -> literal;
          case CompiledPredicate.DEC_ARM_TRUE, CompiledPredicate.DEC_ARM_GE -> Long.MAX_VALUE;
          default -> 0;
        };
        doubleRange(node, predicate.decDblImage[node]);
      }
      default -> {
        // The other nodes have no number.
      }
    }
  }

  /** Whether the numbers that match are those that are not in the range of the leaf. */
  private boolean isInverse(final int node) {
    return predicate.cmpOp[node] == SirixVectorizedExecutor.OP_NE;
  }

  private void doubleRange(final int node, final double literal) {
    // Below the smallest double are only bits of NaN, which would break the order.
    range(node, number -> number < SMALLEST_DOUBLE
        ? -1
        : Double.compare(Double.longBitsToDouble(totalOrder(number)), literal), lowDouble, highDouble, node);
  }

  /** From the bits of a double to a number with the order of {@link Double#compare}, and back. */
  private static long totalOrder(final long bits) {
    return bits ^ bits >> 63 >>> 1;
  }

  /** The numbers that an operator lets through, for {@code !=} those that it does not. */
  private void range(final int node, final Order order, final long[] lows, final long[] highs, final int at) {
    final int operator = predicate.cmpOp[node];
    // Among the numbers that are not below the literal, and among those that are above, the first; if
    // there is one.
    final boolean anyFrom = order.compare(Long.MAX_VALUE) >= 0;
    final boolean anyAbove = order.compare(Long.MAX_VALUE) > 0;
    final long from = first(order, 0);
    final long above = first(order, 1);
    long lowest = Long.MIN_VALUE;
    long highest = Long.MAX_VALUE;
    boolean none = false;
    switch (operator) {
      case SirixVectorizedExecutor.OP_GE -> {
        lowest = from;
        none = !anyFrom;
      }
      case SirixVectorizedExecutor.OP_GT -> {
        lowest = above;
        none = !anyAbove;
      }
      case SirixVectorizedExecutor.OP_LT -> {
        highest = from - 1;
        none = from == Long.MIN_VALUE;
        if (!anyFrom) {
          highest = Long.MAX_VALUE;
        }
      }
      case SirixVectorizedExecutor.OP_LE -> {
        highest = above - 1;
        none = above == Long.MIN_VALUE;
        if (!anyAbove) {
          highest = Long.MAX_VALUE;
        }
      }
      case SirixVectorizedExecutor.OP_EQ, SirixVectorizedExecutor.OP_NE -> {
        lowest = from;
        highest = anyAbove
            ? above - 1
            : Long.MAX_VALUE;
        none = !anyFrom || anyAbove && above == from;
      }
      default -> throw new IllegalStateException("unsupported comparison op: " + operator);
    }
    lows[at] = none
        ? 1
        : lowest;
    highs[at] = none
        ? 0
        : highest;
  }

  /**
   * The smallest number whose comparison gives at least {@code least}, or the largest number if none
   * does.
   */
  private static long first(final Order order, final int least) {
    long from = Long.MIN_VALUE;
    long to = Long.MAX_VALUE;
    while (from < to) {
      final long middle = (from & to) + ((from ^ to) >> 1);
      if (order.compare(middle) >= least) {
        to = middle;
      } else {
        from = middle + 1;
      }
    }
    return from;
  }

  // ==================== PAGES ====================

  /**
   * Go to a page.
   *
   * @return false for a page that has no rows
   */
  boolean open(final KeyValueLeafPage page) {
    return open(page, null);
  }

  /**
   * Count in one fragment of a page the records that match.
   *
   * @param taken the slots that newer fragments have; gets those that this one has
   * @return -1 if some have to be read one by one, which cannot be done in a fragment
   */
  int countFragment(final KeyValueLeafPage page, final long[] taken) {
    final RowPage rows = page.rows();
    if (rows == null || !open(page, taken) || scan.slotCount() != 0) {
      return -1;
    }
    final int matches = count();
    if (scan.slotCount() != 0) {
      return -1;
    }
    rows.addCoveredTo(taken);
    return matches;
  }

  /** How many records of the field the opened page has. */
  int records() {
    int records = 0;
    for (int group = 0; group < scan.groups(); group++) {
      records += lanes.liveCount(group);
    }
    return records;
  }

  private boolean open(final KeyValueLeafPage page, final long @Nullable [] hiddenSlots) {
    if (!scan.open(page, hiddenSlots)) {
      return false;
    }
    if (bitmaps.length == 0) {
      makeRoom();
    }
    Arrays.fill(dictionaries, 0);
    return true;
  }

  /** How many texts of dictionaries were compared so far, for budgets of work. */
  long testedTexts() {
    return testedTexts;
  }

  /** The records that the lanes do not have; after {@link #leaveMatches} also those that match. */
  RowFieldScan scan() {
    return scan;
  }

  /**
   * How many rows of the lanes match. The rows of groups that the lanes do not decide are among the
   * {@link #scan records to read} behind this call, and are not counted.
   */
  int count() {
    int matches = 0;
    for (int group = 0; group < scan.groups(); group++) {
      if (lanes.liveCount(group) != 0) {
        final long[] matching = matchesOrLeaves(group);
        for (int word = 0; word < lanes.rows(group) + 63 >>> 6; word++) {
          matches += Long.bitCount(matching[word]);
        }
      }
    }
    return matches;
  }

  /**
   * Have the matching rows read one by one, for a scan that needs more of them than the predicate
   * does.
   */
  void leaveMatches() {
    for (int group = 0; group < scan.groups(); group++) {
      if (lanes.liveCount(group) != 0) {
        final long[] matching = matchesOrLeaves(group);
        long any = 0;
        for (int word = 0; word < lanes.rows(group) + 63 >>> 6; word++) {
          any |= matching[word];
        }
        if (any != 0) {
          scan.leave(group, matching);
        }
      }
    }
  }

  /**
   * A bit for each row of a group that is live and matches; no bit if the lanes do not decide the
   * group, whose rows are then left to be read one by one.
   */
  private long[] matchesOrLeaves(final int group) {
    final long[] matching = bitmaps[0];
    undecided = false;
    evaluate(group, 0);
    if (undecided) {
      scan.leave(group);
      clear(group, matching);
    } else {
      lanes.keepLive(group, matching);
    }
    return matching;
  }

  // ==================== THE TREE ====================

  private void evaluate(final int group, final int node) {
    final long[] target = bitmaps[node];
    switch (predicate.ops[node]) {
      case CompiledPredicate.OP_ALWAYS_T -> lanes.fill(group, target);
      case CompiledPredicate.OP_ALWAYS_F -> {
        // No other node writes to its bitmap, so that it never has a bit.
      }
      case CompiledPredicate.OP_NOT -> {
        final int child = predicate.children[predicate.childStart[node]];
        evaluate(group, child);
        System.arraycopy(bitmaps[child], 0, target, 0, words(group));
        lanes.invert(group, target);
      }
      case CompiledPredicate.OP_AND -> {
        lanes.fill(group, target);
        long any = -1;
        for (int i = 0; i < predicate.childCount[node] && any != 0; i++) {
          final int child = predicate.children[predicate.childStart[node] + i];
          evaluate(group, child);
          any = 0;
          for (int word = 0; word < words(group); word++) {
            any |= target[word] &= bitmaps[child][word];
          }
        }
      }
      case CompiledPredicate.OP_OR -> {
        clear(group, target);
        for (int i = 0; i < predicate.childCount[node]; i++) {
          final int child = predicate.children[predicate.childStart[node] + i];
          evaluate(group, child);
          for (int word = 0; word < words(group); word++) {
            target[word] |= bitmaps[child][word];
          }
        }
      }
      case CompiledPredicate.OP_BOOL_REF -> {
        final int valueClass = lanes.lane(group, predicate.fieldIdx[node]);
        if (valueClass == ValueClass.BOOLEAN) {
          lanes.selectRange(group, 1, 1, target);
        } else {
          answerForAll(group, target, WhereRules.truthOther(otherKind(group, node, valueClass)));
        }
      }
      case CompiledPredicate.OP_NUM_CMP, CompiledPredicate.OP_FP_CMP, CompiledPredicate.OP_DEC_CMP ->
        compareNumbers(group, node, target);
      case CompiledPredicate.OP_STR_EQ, CompiledPredicate.OP_STR_NE, CompiledPredicate.OP_STR_CMP,
          CompiledPredicate.OP_STR_CONTAINS ->
        compareTexts(group, node, target);
      default -> throw new IllegalStateException("bad opcode " + predicate.ops[node]);
    }
  }

  /** What the rows of a group have instead of a value of the type that a leaf asks for. */
  private byte otherKind(final int group, final int node, final int valueClass) {
    if (valueClass == RowLanes.MISSING) {
      return WhereRules.MISSING;
    }
    return lanes.kind(group, predicate.fieldIdx[node]) == KeyValueLeafPage.FUSED_OBJECT_NAMED_NULL_KIND_ID
        ? WhereRules.NULL
        : WhereRules.COMPLEX; // or a value of another type: both are for the evaluator
  }

  /** The answer of a leaf that is the same for all rows of a group, or none. */
  private void answerForAll(final int group, final long[] target, final byte answer) {
    if (answer == WhereRules.TRUE) {
      lanes.fill(group, target);
    } else {
      clear(group, target);
      undecided |= answer == WhereRules.UNDECIDED;
    }
  }

  private int words(final int group) {
    return lanes.rows(group) + 63 >>> 6;
  }

  private void clear(final int group, final long[] target) {
    Arrays.fill(target, 0, words(group), 0);
  }

  // ==================== NUMBERS ====================

  private void compareNumbers(final int group, final int node, final long[] target) {
    final int valueClass = lanes.lane(group, predicate.fieldIdx[node]);
    switch (valueClass) {
      case ValueClass.INTEGER, ValueClass.LONG -> {
        lanes.selectRange(group, low[node], high[node], target);
        // For a decimal literal that is no whole number the range is that of the operator itself.
        if (isInverse(node) && (predicate.ops[node] != CompiledPredicate.OP_DEC_CMP
            || predicate.decLongArm[node] == CompiledPredicate.DEC_ARM_NE)) {
          lanes.invert(group, target);
        }
      }
      case ValueClass.DOUBLE -> compareDoubles(group, node, target);
      case ValueClass.NUMBER_BYTES -> compareNumbersOfBytes(group, node, target);
      default ->
        answerForAll(group, target,
            WhereRules.compareOther(otherKind(group, node, valueClass), predicate.cmpOp[node]));
    }
  }

  private void compareDoubles(final int group, final int node, final long[] target) {
    numbers = LongArrays.grow(numbers, lanes.rows(group), 0);
    lanes.numbers(group, numbers);
    clear(group, target);
    final long from = lowDouble[node];
    final long to = highDouble[node];
    final long inverse = isInverse(node)
        ? 1
        : 0;
    final int rows = lanes.rows(group);
    for (int row = 0; row < rows; row++) {
      final long number = totalOrder(numbers[row]);
      final long in = number >= from && number <= to
          ? 1
          : 0;
      target[row >>> 6] |= (in ^ inverse) << row;
    }
  }

  private void compareNumbersOfBytes(final int group, final int node, final long[] target) {
    final int different = lanes.different();
    if (different != 0) {
      if (isNewDictionary(node, different)) {
        final long[] found = satisfying[node];
        for (int code = 0; code < different; code++) {
          if (isNumberOfBytesIn(node, lanes.textOfCode(code))) {
            found[code >>> 6] |= 1L << code;
          }
        }
      }
      lanes.selectTexts(group, satisfying[node], target);
      return;
    }
    clear(group, target);
    final int rows = lanes.rows(group);
    texts = LongArrays.grow(texts, rows, 0);
    lanes.ownTexts(group, texts);
    for (int row = 0; row < rows; row++) {
      if (isNumberOfBytesIn(node, texts[row])) {
        target[row >>> 6] |= 1L << row;
      }
    }
  }

  private boolean isNumberOfBytesIn(final int node, final long found) {
    final long unscaled = lanes.decimal(found, scale);
    return scale[0] == KeyValueLeafPage.DECIMAL_SCALE_UNAVAILABLE
        ? isNumberIn(node, lanes.numberOf(found))
        : isDecimalIn(node, unscaled, scale[0]);
  }

  /**
   * The literal is brought to the scale of the decimals once, so that decimals are compared as whole
   * numbers.
   */
  private boolean isDecimalIn(final int node, final long unscaled, final int digits) {
    long[] bounds = decimalBounds[node];
    if (bounds == null) {
      bounds = decimalBounds[node] = new long[3 * SCALES];
    }
    final int at = 3 * digits;
    if (bounds[at + 2] == 0) {
      final long[] one = new long[1];
      final long[] other = new long[1];
      range(node, number -> compareDecimal(node, BigDecimal.valueOf(number, digits)), one, other, 0);
      bounds[at] = one[0];
      bounds[at + 1] = other[0];
      bounds[at + 2] = 1;
    }
    return (unscaled >= bounds[at] && unscaled <= bounds[at + 1]) != isInverse(node);
  }

  private int compareDecimal(final int node, final BigDecimal number) {
    return switch (predicate.ops[node]) {
      case CompiledPredicate.OP_NUM_CMP -> number.compareTo(BigDecimal.valueOf(predicate.longLit[node]));
      case CompiledPredicate.OP_FP_CMP -> Double.compare(number.doubleValue(), predicate.dblLit[node]);
      default -> number.compareTo(predicate.decLit[node]);
    };
  }

  private boolean isNumberIn(final int node, final Number number) {
    return SirixVectorizedExecutor.isNumberIn(predicate, node, number);
  }

  // ==================== TEXTS AND TIMES ====================

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void compareTexts(final int group, final int node, final long[] target) {
    final int valueClass = lanes.lane(group, predicate.fieldIdx[node]);
    switch (valueClass) {
      case ValueClass.TEXT -> {
        final int different = lanes.different();
        final MemorySegment memory = lanes.memory();
        if (different != 0) {
          if (isNewDictionary(node, different)) {
            final long[] found = satisfying[node];
            int code = 0;
            for (; code < different; code++) {
              if (isTextIn(node, memory, lanes.textOfCode(code))) {
                found[code >>> 6] |= 1L << code;
              }
            }
            testedTexts += code;
          }
          lanes.selectTexts(group, satisfying[node], target);
          return;
        }
        clear(group, target);
        final int rows = lanes.rows(group);
        texts = LongArrays.grow(texts, rows, 0);
        lanes.ownTexts(group, texts);
        for (int row = 0; row < rows; row++) {
          if (isTextIn(node, memory, texts[row])) {
            target[row >>> 6] |= 1L << row;
          }
        }
      }
      case ValueClass.DATE, ValueClass.TIME_T, ValueClass.TIME_SPACE, ValueClass.TIME_Z, ValueClass.TIME_MILLIS ->
        compareTimes(group, node, valueClass, target);
      default -> {
        final byte kind = otherKind(group, node, valueClass);
        answerForAll(group, target, switch (predicate.ops[node]) {
          case CompiledPredicate.OP_STR_CONTAINS -> WhereRules.containsOther(kind);
          case CompiledPredicate.OP_STR_EQ -> WhereRules.compareOther(kind, SirixVectorizedExecutor.OP_EQ);
          case CompiledPredicate.OP_STR_NE -> WhereRules.compareOther(kind, SirixVectorizedExecutor.OP_NE);
          default -> WhereRules.compareOther(kind, predicate.cmpOp[node]);
        });
      }
    }
  }

  /**
   * Go to the texts of the dictionary of the lane that satisfy a leaf.
   *
   * @return whether they have to be found; not when a group in front has the same dictionary, as the
   *         groups of a page mostly do
   */
  private boolean isNewDictionary(final int node, final int different) {
    final long found = lanes.dictionary();
    if (dictionaries[node] == found) {
      return false;
    }
    dictionaries[node] = found;
    if (satisfying[node] == null) {
      satisfying[node] = new long[WORDS];
    }
    Arrays.fill(satisfying[node], 0, different + 63 >>> 6, 0);
    return true;
  }

  private byte[] literal(final int node) {
    return predicate.strLiteralBytes[predicate.strIdx[node]];
  }

  private boolean isTextIn(final int node, final MemorySegment memory, final long found) {
    final int offset = (int) found;
    final int length = (int) (found >>> 32);
    final byte[] literal = literal(node);
    return switch (predicate.ops[node]) {
      case CompiledPredicate.OP_STR_EQ -> isEqual(memory, offset, length, literal);
      case CompiledPredicate.OP_STR_NE -> !isEqual(memory, offset, length, literal);
      case CompiledPredicate.OP_STR_CMP -> {
        final int order = compare(memory, offset, length, literal);
        yield switch (predicate.cmpOp[node]) {
          case SirixVectorizedExecutor.OP_GT -> order > 0;
          case SirixVectorizedExecutor.OP_LT -> order < 0;
          case SirixVectorizedExecutor.OP_GE -> order >= 0;
          case SirixVectorizedExecutor.OP_LE -> order <= 0;
          default -> throw new IllegalStateException("bad STR_CMP direction " + predicate.cmpOp[node]);
        };
      }
      default -> contains(memory, offset, length, literal);
    };
  }

  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private static boolean isEqual(final MemorySegment memory, final int offset, final int length, final byte[] literal) {
    if (length != literal.length) {
      return false;
    }
    for (int i = 0; i < length; i++) {
      if (memory.get(ValueLayout.JAVA_BYTE, offset + i) != literal[i]) {
        return false;
      }
    }
    return true;
  }

  /** The bytes of UTF-8 without a sign have the order of the code points. */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  private static int compare(final MemorySegment memory, final int offset, final int length, final byte[] literal) {
    final int both = Math.min(length, literal.length);
    for (int i = 0; i < both; i++) {
      final int difference = (memory.get(ValueLayout.JAVA_BYTE, offset + i) & 0xFF) - (literal[i] & 0xFF);
      if (difference != 0) {
        return difference;
      }
    }
    return length - literal.length;
  }

  private static boolean contains(final MemorySegment memory, final int offset, final int length,
      final byte[] literal) {
    if (literal.length == 0) {
      return true;
    }
    final byte first = literal[0];
    for (int at = offset, last = offset + length - literal.length; at <= last; at++) {
      if (memory.get(ValueLayout.JAVA_BYTE, at) == first && isEqual(memory, at, literal.length, literal)) {
        return true;
      }
    }
    return false;
  }

  private void compareTimes(final int group, final int node, final int timeClass, final long[] target) {
    if (predicate.ops[node] == CompiledPredicate.OP_STR_CONTAINS) {
      final MemorySegment written = MemorySegment.ofArray(text);
      final byte[] literal = literal(node);
      clear(group, target);
      final int rows = lanes.rows(group);
      for (int row = 0; row < rows; row++) {
        if (contains(written, 0, lanes.copyText(row, text), literal)) {
          target[row >>> 6] |= 1L << row;
        }
      }
      return;
    }
    long[] bounds = timeBounds[node];
    if (bounds == null) {
      bounds = timeBounds[node] = new long[3 * CLASSES];
    }
    final int at = 3 * timeClass;
    if (bounds[at + 2] == 0) {
      bounds[at] = TimeBounds.firstFrom(literal(node), timeClass, true);
      bounds[at + 1] = TimeBounds.firstFrom(literal(node), timeClass, false);
      bounds[at + 2] = 1;
    }
    final long from = bounds[at];
    final long above = bounds[at + 1];
    switch (predicate.ops[node]) {
      case CompiledPredicate.OP_STR_EQ -> lanes.selectRange(group, from, above - 1, target);
      case CompiledPredicate.OP_STR_NE -> {
        lanes.selectRange(group, from, above - 1, target);
        lanes.invert(group, target);
      }
      default -> {
        switch (predicate.cmpOp[node]) {
          case SirixVectorizedExecutor.OP_GT -> lanes.selectRange(group, above, Long.MAX_VALUE, target);
          case SirixVectorizedExecutor.OP_LT -> lanes.selectRange(group, Long.MIN_VALUE, from - 1, target);
          case SirixVectorizedExecutor.OP_GE -> lanes.selectRange(group, from, Long.MAX_VALUE, target);
          case SirixVectorizedExecutor.OP_LE -> lanes.selectRange(group, Long.MIN_VALUE, above - 1, target);
          default -> throw new IllegalStateException("bad STR_CMP direction " + predicate.cmpOp[node]);
        }
      }
    }
  }
}
