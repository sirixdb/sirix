/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.FormatReservations;

/** The constants of the body of a row page (FMT-262), for whoever writes or reads one. */
final class RowPageLayout {

  static final int MAX_ROWS = RowRecords.SLOTS;
  /** Shapes on one page, and also values and columns: a page has no more records. */
  static final int MAX_SHAPES = RowRecords.SLOTS;
  static final int MAX_LISTED = 7 * RowRecords.SLOTS + ShapeExtension.MAX_KEYS;

  static final int HEADER_BYTES = Long.BYTES;
  static final int SHAPE_NUMBER_BYTES = 3;

  // The header word.
  static final int FLAG_GAP_LANE = 1;
  static final int FLAG_GAP_LIST = 1 << 1;
  static final int FLAG_LISTED = 1 << 2;
  static final int FLAG_OWN_TEXTS = 1 << 3;
  static final int FLAG_LABELS = 1 << 4;
  static final int FLAG_HASHES = 1 << 5;
  static final int KNOWN_FLAGS = FLAG_GAP_LANE | FLAG_GAP_LIST | FLAG_LISTED | FLAG_OWN_TEXTS | FLAG_LABELS
      | FLAG_HASHES;
  static final int ROWS_SHIFT = 16;
  static final int SHAPES_SHIFT = 26;
  static final int FIRST_SLOT_SHIFT = 36;
  static final int TEN_BITS = 0x3FF;
  /** Bits 8 to 15 and 46 to 63. */
  static final long ZERO_HEADER_BITS = 0xFFFF_C000_0000_FF00L;

  static final int GAP_LIST_BITS = 20;
  static final int GAP_LANE_BITS = 10;

  /** No field that shares a word is wider; a number column of more bits has 64. */
  static final int MAX_SHARED_BITS = 56;
  /** A group takes fields as long as they have at most this many bits together. */
  static final int GROUP_BITS = 56;

  // The five lanes of a row: three links, two revisions.
  static final int LANES = 5;
  static final int LINK_LANES = 3;

  static final int WIDTH_MASK = 0x7F;
  static final int LINK_NULL = 1 << 8;
  static final int LINK_OUTLIERS = 1 << 9;
  static final int LINK_RELATIVE = 1 << 10;
  static final int LINK_BASE_SHIFT = 11;
  static final int LINK_OUTLIER_SHIFT = 13;
  static final int LINK_ZERO_BITS = 1 << 7 | 1 << 15;

  static final int REVISION_DICTIONARY = 1 << 11;
  static final int REVISION_SIZE_SHIFT = 12;
  static final int REVISION_ZERO_BITS = 1 << 7 | 7 << 8 | 3 << 14;
  static final int MAX_REVISIONS_IN_DICTIONARY = 64;

  static final int LISTED_SIZE_SHIFT = 14;
  static final int LISTED_COUNT_MASK = (1 << LISTED_SIZE_SHIFT) - 1;
  /** What a listed value belongs to, behind the five links of {@link RowRecords}. */
  static final int LISTED_CHILDREN = 5;
  static final int LISTED_DESCENDANTS = 6;
  /** The key of a namespace or an attribute; an element can have several. */
  static final int LISTED_KEY = 7;
  static final int LISTED_SLOT_SHIFT = 3;

  // Descriptors of columns.
  static final int COLUMN_WIDTH_SHIFT = 8;
  static final int NUMBER_SIZE_MASK = 3;
  static final int NUMBER_DIVISOR = 1 << 2;
  static final int NUMBER_ZERO_BITS = 0xF8 | 1 << 15;
  /** The bit of a text column that a later version may use. */
  static final int TEXT_RESERVED_BITS = FormatReservations.RESERVED_ROW_PAGE_TEXT_CODED_BIT;
  static final int TEXT_NUMBERS = 1 << 1;
  static final int TEXT_OWN = 1 << 2;
  static final int TEXT_DIVISOR = 1 << 3;
  static final int TEXT_BASE_SHIFT = 4;
  static final int TEXT_LETTERS = 1 << 6;
  static final int TEXT_PACKED_DICTIONARY = 1 << 7;
  static final int MAX_DIVISOR = (1 << 27) - 1;
  /** The largest divisor of a text column with numbers; a reader has one bit less for it. */
  static final int MAX_TEXT_DIVISOR = (1 << 26) - 1;

  /** The number of shapes that a page with this header has. */
  static int shapesOf(final long header) {
    return ((int) (header >>> SHAPES_SHIFT) & TEN_BITS) + 1;
  }

  /** How many bits hold the numbers up to {@code largest}, which is read as unsigned. */
  static int bits(final long largest) {
    return Long.SIZE - Long.numberOfLeadingZeros(largest);
  }

  /** The width of a number column: 57 to 63 bits become 64. */
  static int numberBits(final long largest) {
    final int bits = bits(largest);
    return bits > MAX_SHARED_BITS
        ? Long.SIZE
        : bits;
  }

  /** The logarithm of the smallest size of 1, 2, 4 or 8 bytes that holds {@code value}. */
  static int sizeCode(final long value) {
    return value == (byte) value
        ? 0
        : value == (short) value
            ? 1
            : value == (int) value
                ? 2
                : 3;
  }

  /** Bytes of a packed lane. */
  static long laneBytes(final int count, final int width) {
    return ((long) count * width + 7) >>> 3;
  }

  private RowPageLayout() {}
}
