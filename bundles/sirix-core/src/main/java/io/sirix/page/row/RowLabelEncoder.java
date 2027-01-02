/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import static io.sirix.page.row.RowLabels.CHILD;
import static io.sirix.page.row.RowLabels.DIVISIONS;
import static io.sirix.page.row.RowLabels.NO_DIVISION;
import static io.sirix.page.row.RowPageLayout.bits;
import static io.sirix.page.row.RowRecords.PARENT;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;

/**
 * Finds the records whose label follows from the root of their row, which is rule 9 of FMT-261, and writes the labels of the
 * roots (FMT-262). Only pages with labels come here.
 */
final class RowLabelEncoder {

  private static final int TABLE_BITS = 11;
  /** The step, the number of prefixes, the width of an offset, and a descriptor with its base and divisor. */
  private static final int HEAD_BYTES = Integer.BYTES + Short.BYTES + 1 + Short.BYTES + Long.BYTES + Integer.BYTES;

  /** The distance of siblings on this page. */
  private int step;
  /** Some label is one that no row page has. */
  private boolean refused;

  // The row that is being divided from the rest.
  private int lastOfRoot;
  private int sortOfRoot;
  private long rootAt;
  private int frontOfRoot;
  private int siblings;
  /** For each record of the row how many children, attributes and namespaces it has there. */
  private final int[] counts = new int[RowRecords.SLOTS];

  /** For each row the bytes of the label of its root in front of the last division, or -1 if it has no division. */
  private final int[] front = new int[RowPageLayout.MAX_ROWS];
  private final int[] last = new int[RowPageLayout.MAX_ROWS];

  private final int[] prefixOfRow = new int[RowPageLayout.MAX_ROWS];
  private final int[] table = new int[1 << TABLE_BITS];
  private final int[] rowOfPrefix = new int[RowPageLayout.MAX_ROWS];
  private final long[] numbers = new long[RowPageLayout.MAX_ROWS];
  private final long[] codes = new long[RowPageLayout.MAX_ROWS];
  private final long[] words = new long[RowPageLayout.MAX_ROWS + 1];

  /** Another page begins. */
  void start(final int stepOfPage) {
    step = stepOfPage;
    refused = false;
  }

  /** Whether the page has to keep the slotted form because of its labels. */
  boolean isRefused() {
    return refused;
  }

  /** A record starts a row. */
  void startRow(final RowRecords records, final int recordIndex, final int row) {
    counts[recordIndex] = 0;
    siblings = 0;
    final int length = records.labelLength[recordIndex];
    final int kind = records.kind[recordIndex];
    sortOfRoot = RowLabels.sort(kind);
    rootAt = records.labelAt[recordIndex];
    lastOfRoot = NO_DIVISION;
    front[row] = -1;
    if (RowLabels.isWithoutDivision(kind)) {
      refused |= length != 0;
      return;
    }
    final long lastAt = length == 0
        ? -1
        : RowLabels.lastDivision(records.labels, rootAt, length);
    if (lastAt < 0) {
      refused = true;
      return;
    }
    frontOfRoot = (int) (lastAt - rootAt);
    lastOfRoot = RowLabels.read(records.labels, lastAt, length - frontOfRoot);
    front[row] = frontOfRoot;
    last[row] = lastOfRoot;
  }

  /**
   * Whether the label of a record that may be in the row in front of it follows from the root. The records of a row are asked
   * for one by one.
   *
   * @param root the first record of the row
   */
  boolean follows(final RowRecords records, final int recordIndex, final int root) {
    counts[recordIndex] = 0;
    final int length = records.labelLength[recordIndex];
    final int kind = records.kind[recordIndex];
    if (RowLabels.isWithoutDivision(kind) || length == 0) {
      refused |= (length == 0) != RowLabels.isWithoutDivision(kind);
      return true;
    }
    final int sort = RowLabels.sort(kind);
    final long parent = records.link[PARENT][recordIndex];
    if (parent == records.link[PARENT][root]) {
      return sort == sortOfRoot && lastOfRoot != NO_DIVISION && isLabel(records, recordIndex, rootAt, frontOfRoot, CHILD,
          lastOfRoot + (long) ++siblings * step);
    }
    final int place = root + (int) (parent - records.key(root));
    final int inFront = RowLabels.count(counts[place], sort);
    counts[place] = RowLabels.oneMore(counts[place], sort);
    return isLabel(records, recordIndex, records.labelAt[place], records.labelLength[place], sort,
        RowLabels.division(inFront, step));
  }

  /** Whether the label of a record has these bytes in front, then the division for its sort if it is no child, then this one. */
  private static boolean isLabel(final RowRecords records, final int recordIndex, final long frontAt, final int frontLength,
      final int sort, final long division) {
    if (division >= DIVISIONS) {
      return false;
    }
    final MemorySegment labels = records.labels;
    final long at = records.labelAt[recordIndex];
    final int between = sort == CHILD
        ? 0
        : 1;
    final int bytes = RowLabels.bytesOf((int) division);
    final long lastAt = at + frontLength + between;
    return records.labelLength[recordIndex] == frontLength + between + bytes
        && RowLabels.bytesAt(labels.get(ValueLayout.JAVA_BYTE, lastAt)) == bytes
        && RowLabels.read(labels, lastAt, bytes) == division
        && (between == 0 || labels.get(ValueLayout.JAVA_BYTE, lastAt - 1) == RowLabels.byteOf(sort))
        && isEqual(labels, at, frontAt, frontLength);
  }

  private static boolean isEqual(final MemorySegment labels, final long one, final long other, final int length) {
    for (int i = 0; i < length; i++) { // a few bytes
      if (labels.get(ValueLayout.JAVA_BYTE, one + i) != labels.get(ValueLayout.JAVA_BYTE, other + i)) {
        return false;
      }
    }
    return true;
  }

  /** The labels of so many rows, and those beside them, have at most so many bytes on the page. */
  long mostBytes(final int rows, final @Nullable LabelsBesideRows beside) {
    long bytes = HEAD_BYTES + (rows + 1L) * (Long.BYTES + Integer.BYTES) + 2 + Short.BYTES + (beside == null
        ? 0
        : beside.storedBytes());
    for (int row = 0; row < rows; row++) {
      bytes += Math.max(0, front[row]);
    }
    return bytes;
  }

  /** Write the labels of the roots. The caller has made room for {@link #mostBytes}. */
  void write(final RowRecords records, final RowSplitter rows, final RowBytes out) {
    int labelled = 0;
    for (int row = 0; row < rows.rows; row++) {
      if (front[row] >= 0) {
        numbers[labelled++] = last[row];
      }
    }
    final int prefixes = findPrefixes(records, rows);
    int bytes = 0;
    for (int prefix = 0; prefix < prefixes; prefix++) {
      bytes += front[rowOfPrefix[prefix]];
    }
    out.append(step, Integer.BYTES);
    out.append(prefixes, Short.BYTES);
    final int offsetBits = Math.max(1, bits(bytes));
    out.append(offsetBits, 1);
    final int width = RowColumnEncoder.describeNumbers(numbers, codes, 0, labelled, true, out);
    final int prefixBits = bits(prefixes - 1L);
    int next = 0;
    for (int row = 0; row < rows.rows; row++) {
      words[row] = front[row] < 0
          ? 0
          : prefixOfRow[row] | codes[next++] << prefixBits;
    }
    out.appendLane(words, 0, rows.rows, prefixBits + width);
    int end = 0;
    for (int prefix = 0; prefix < prefixes; prefix++) {
      words[prefix] = end;
      end += front[rowOfPrefix[prefix]];
    }
    words[prefixes] = end;
    out.appendLane(words, 0, prefixes + 1, offsetBits);
    for (int prefix = 0; prefix < prefixes; prefix++) {
      final int row = rowOfPrefix[prefix];
      out.appendText(records.labels, records.labelAt[rows.firstRecord[row]], front[row]);
    }
    final LabelsBesideRows beside = records.beside;
    out.append(beside == null
        ? 0
        : beside.count(), Short.BYTES);
    if (beside != null) {
      beside.write(out);
    }
  }

  /** Number the different fronts of the labels in the order of their first use, and return how many there are. */
  private int findPrefixes(final RowRecords records, final RowSplitter rows) {
    Arrays.fill(table, 0);
    int prefixes = 0;
    int before = -1;
    for (int row = 0; row < rows.rows; row++) {
      final int length = front[row];
      if (length < 0) {
        continue;
      }
      if (before < 0 || !haveOneFront(records, rows, before, row)) {
        final long at = records.labelAt[rows.firstRecord[row]];
        int slot = (int) RowBytes.hash(records.labels, at, length) & table.length - 1;
        while (table[slot] != 0 && !haveOneFront(records, rows, rowOfPrefix[table[slot] - 1], row)) {
          slot = slot + 1 & table.length - 1;
        }
        if (table[slot] == 0) {
          rowOfPrefix[prefixes] = row;
          table[slot] = ++prefixes;
        }
        prefixOfRow[row] = table[slot] - 1;
      } else {
        prefixOfRow[row] = prefixOfRow[before];
      }
      before = row;
    }
    return prefixes;
  }

  private boolean haveOneFront(final RowRecords records, final RowSplitter rows, final int one, final int other) {
    return front[one] == front[other] && isEqual(records.labels, records.labelAt[rows.firstRecord[one]],
        records.labelAt[rows.firstRecord[other]], front[one]);
  }
}
