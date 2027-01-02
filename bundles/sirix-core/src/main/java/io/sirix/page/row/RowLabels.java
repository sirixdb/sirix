/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * The labels of the records of a row (FMT-262, <em>Labels</em>): the DeweyIDs. A row stores the one of its root, and every
 * other one follows from it. What it takes for that is a <em>step</em> for each record of a shape, in one int:
 *
 * <pre>
 * bits 0-9    how many records of the row in front of it have the same parent, and are children, attributes or namespaces as it is
 * bits 10-11  which of the three it is
 * bits 12-22  the place in the row of its parent plus one, or 0 if it has the parent of the root
 * bit  23     the root of the row has no division: a document root, or a removed marker
 * </pre>
 *
 * <p>
 * The divisions that a row page has take 1 to 4 whole bytes each, the more the larger they are.
 */
final class RowLabels {

  /** From here on a division ends within a byte, and no row has it. */
  static final int DIVISIONS = 270_549_119;
  /** What no division is. */
  static final int NO_DIVISION = -1;
  static final int MOST_BYTES_OF_DIVISION = 4;

  // The first division of each length.
  private static final int TWO_BYTES = 127;
  private static final int THREE_BYTES = 16_511;
  private static final int FOUR_BYTES = 2_113_663;

  static final int CHILD = 0;
  static final int ATTRIBUTE = 1;
  static final int NAMESPACE = 2;

  static final int STEP_COUNT = 0x3FF;
  static final int STEP_SORT_SHIFT = 10;
  static final int STEP_SORT = 3;
  static final int STEP_PARENT_SHIFT = 12;
  static final int STEP_PARENT = 0x7FF;
  static final int STEP_NO_LABEL = 1 << 23;

  /** Counts for the children, the attributes and the namespaces of a record, in one int. */
  private static final int COUNT_BITS = 10;

  private RowLabels() {}

  /** Whether a kind is an attribute, a namespace or a child of its parent. */
  static int sort(final int kind) {
    final int fields = RowRecordKinds.fields(kind);
    return (fields & RowRecordKinds.PARENT_ONLY) == 0
        ? CHILD
        : (fields & RowRecordKinds.HASH_LAST) == 0
            ? ATTRIBUTE
            : NAMESPACE;
  }

  /** The byte of the division between the label of a parent and that of an attribute, which is 1, or of a namespace, which is 0. */
  static int byteOf(final int sort) {
    return sort == ATTRIBUTE
        ? 2
        : 1;
  }

  /** Whether a kind has no division: a removed marker, a document root. */
  static boolean isWithoutDivision(final int kind) {
    return (RowRecordKinds.fields(kind) & (RowRecordKinds.SIBLINGS | RowRecordKinds.PARENT_ONLY)) == 0;
  }

  /** How many of this sort a packed count has. */
  static int count(final int counts, final int sort) {
    return counts >>> sort * COUNT_BITS & STEP_COUNT;
  }

  /** A packed count with one more of a sort. */
  static int oneMore(final int counts, final int sort) {
    return counts + (1 << sort * COUNT_BITS);
  }

  /** The last division of a child, attribute or namespace with so many of them in front of it in the row. */
  static long division(final int inFront, final int step) {
    return (long) inFront * step + step + 1;
  }

  static int bytesOf(final int division) {
    return division < TWO_BYTES
        ? 1
        : division < THREE_BYTES
            ? 2
            : division < FOUR_BYTES
                ? 3
                : MOST_BYTES_OF_DIVISION;
  }

  /** The bytes of a division from the highest to the lowest. */
  private static int encode(final int division, final int bytes) {
    return switch (bytes) {
      case 1 -> division + 1;
      case 2 -> 0x8000 | division - TWO_BYTES;
      case 3 -> 0xC0_0000 | division - THREE_BYTES;
      default -> 0xE000_0000 | division - FOUR_BYTES;
    };
  }

  /**
   * Write a division so that it ends in front of {@code end}.
   *
   * @return where it starts
   */
  static int writeInFront(final byte[] target, final int end, final int division) {
    final int bytes = bytesOf(division);
    int encoded = encode(division, bytes);
    int at = end;
    for (int i = 0; i < bytes; i++, encoded >>>= Byte.SIZE) {
      target[--at] = (byte) encoded;
    }
    return at;
  }

  /** How many bytes a division has that starts with this byte, 0 if none of a row page does. */
  static int bytesAt(final byte first) {
    final int octet = first & 0xFF;
    return octet == 0 || octet >= 0xF0
        ? 0
        : octet < 0x80
            ? 1
            : octet < 0xC0
                ? 2
                : octet < 0xE0
                    ? 3
                    : MOST_BYTES_OF_DIVISION;
  }

  /** The division of so many bytes, as {@link #bytesAt} told them. */
  static int read(final MemorySegment source, final long at, final int bytes) {
    int encoded = 0;
    for (int i = 0; i < bytes; i++) {
      encoded = encoded << Byte.SIZE | source.get(ValueLayout.JAVA_BYTE, at + i) & 0xFF;
    }
    return switch (bytes) {
      case 1 -> encoded - 1;
      case 2 -> (encoded & 0x3FFF) + TWO_BYTES;
      case 3 -> (encoded & 0x1F_FFFF) + THREE_BYTES;
      default -> (encoded & 0xFFF_FFFF) + FOUR_BYTES;
    };
  }

  /**
   * Where the last division of a label starts.
   *
   * @param length the bytes of the label, at least one
   * @return its place, or -1 if the label is not the encoding of divisions that a row page can have
   */
  static long lastDivision(final MemorySegment source, final long start, final int length) {
    final long end = start + length;
    long at = start;
    while (true) {
      final int bytes = bytesAt(source.get(ValueLayout.JAVA_BYTE, at));
      if (bytes == 0 || at + bytes > end) {
        return -1;
      }
      if (at + bytes == end) {
        return at;
      }
      at += bytes;
    }
  }

  /**
   * Write the step of each record of a shape.
   *
   * @param entries has the {@link ShapeEntry} records of the shape from {@code firstLong} on
   * @param counts scratch space for a count of each record
   * @param steps gets the steps from {@code at} on
   * @return the number of records behind the root that have its parent, or -1 if one of them is of another sort than the root
   */
  static int writeSteps(final long[] entries, final int firstLong, final int records, final int[] counts, final int[] steps,
      final int at) {
    final int kindOfRoot = ShapeEntry.kind(entries[firstLong + ShapeEntry.HEAD]);
    final int sortOfRoot = sort(kindOfRoot);
    steps[at] = isWithoutDivision(kindOfRoot)
        ? STEP_NO_LABEL
        : 0;
    counts[0] = 0;
    int siblings = 0;
    for (int place = 1, entry = firstLong + ShapeEntry.LONGS; place < records; place++, entry += ShapeEntry.LONGS) {
      counts[place] = 0;
      final int kind = ShapeEntry.kind(entries[entry + ShapeEntry.HEAD]);
      if (isWithoutDivision(kind)) { // a run of removed markers
        steps[at + place] = STEP_NO_LABEL;
        continue;
      }
      final int sort = sort(kind);
      final int parent = place + ShapeEntry.parent(entries[entry + ShapeEntry.NAME]);
      if (parent >= 0 && parent < place) {
        final int inFront = count(counts[parent], sort);
        counts[parent] = oneMore(counts[parent], sort);
        steps[at + place] = inFront | sort << STEP_SORT_SHIFT | parent + 1 << STEP_PARENT_SHIFT;
      } else if (sort == sortOfRoot) {
        steps[at + place] = ++siblings; // its last division stands where that of the root does, whatever it is
      } else {
        return -1;
      }
    }
    return siblings;
  }
}
