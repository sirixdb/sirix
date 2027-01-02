/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

/**
 * One record of a shape in memory (FMT-261): four longs, so that the next record of a row is an
 * addition away and a record is in one cache line.
 *
 * <pre>
 *            63          48 47          32 31          16 15     8 7      0
 * HEAD       path node key (32)           | value index  | beside (1) | class (7) | kind
 * NAME       right sibling | parent       | name key (32)
 * LINKS      free          | last child   | first child  | left sibling
 * COUNTS     extension (32)               | descendants  | children
 * </pre>
 *
 * A link is a distance in node keys or one of the four marks below, which no distance can be: it is
 * at most 1,024, as the slot behind a row is no further away and a link out of the row at most 64. What the kinds of XML
 * have besides, and JSON never has, is in the {@link ShapeExtension} behind the records of the shape.
 */
public final class ShapeEntry {

  /** Longs of a record. */
  public static final int LONGS = 4;

  static final int HEAD = 0;
  static final int NAME = 1;
  static final int LINKS = 2;
  static final int COUNTS = 3;

  /** The record has no such link, or its kind has none. */
  public static final int NONE = Short.MIN_VALUE;
  /** The link leaves the row; the page lists it. */
  public static final int LISTED = Short.MIN_VALUE + 1;
  /** The parent is that of the root. */
  public static final int AS_ROOT = Short.MIN_VALUE + 2;
  /** The link of the root of a row; it is in a link lane of the page. */
  public static final int IN_LANE = Short.MIN_VALUE + 3;

  /** The count is listed on the page. */
  public static final int COUNT_LISTED = -1;
  /** The resource has no descendant counts. */
  public static final int COUNT_ABSENT = -2;

  /** The value index of a record without a value. */
  public static final int NO_VALUE = 0xFFFF;

  /** The child count that a shape can hold, and the largest number of records of a shape. */
  static final int MAX_COUNT = 1_024;

  /**
   * A link that leaves the row by at most so many node keys is part of the shape, and so is such a
   * descendant count. An object whose fields did not change with it has these again and again; what
   * grows with a list is above the limit soon and gives no more shapes.
   */
  static final int NEAR = 64;

  /** The bit of a head that says that the page has no complete record: a removed marker, or an overflow value. */
  static final int BESIDE = 1 << 15;

  private ShapeEntry() {}

  static long head(final int kind, final int valueClass, final int valueIndex, final int pathNodeKey) {
    final int beside = kind == RowRecordKinds.REMOVED || ValueClass.isOverflow(valueClass)
        ? BESIDE
        : 0;
    return kind | beside | (long) valueClass << 8 | (long) valueIndex << 16 | (long) pathNodeKey << 32;
  }

  /** The same first long with another path node key. */
  static long withPath(final long head, final int pathNodeKey) {
    return head & 0xFFFF_FFFFL | (long) pathNodeKey << 32;
  }

  static long name(final int nameKey, final int parent, final int rightSibling) {
    return nameKey & 0xFFFF_FFFFL | (parent & 0xFFFFL) << 32 | (long) rightSibling << 48;
  }

  /** @param hashesInFront how many records in front of this one in the shape store a hash: it follows from their kinds */
  static long links(final int leftSibling, final int firstChild, final int lastChild, final int hashesInFront) {
    return leftSibling & 0xFFFFL | (firstChild & 0xFFFFL) << 16 | (lastChild & 0xFFFFL) << 32 | (long) hashesInFront << 48;
  }

  static long counts(final int children, final int descendants) {
    return children & 0xFFFFL | (descendants & 0xFFFFL) << 16;
  }

  /** The record kind; {@code head} is the first long of a record. */
  public static int kind(final long head) {
    return (int) head & 0xFF;
  }

  /** The value class, {@link ValueClass#NONE} for a kind without a value. */
  public static int valueClass(final long head) {
    return (int) head >>> 8 & 0x7F;
  }

  /** How many values stand in front of this one in the shape, or {@link #NO_VALUE}. */
  public static int valueIndex(final long head) {
    return (int) head >>> 16;
  }

  /** The path node key, 0 for a kind without one. */
  public static int pathNodeKey(final long head) {
    return (int) (head >>> 32);
  }

  /** The name key, 0 for a kind without one; {@code name} is the second long of a record. */
  public static int nameKey(final long name) {
    return (int) name;
  }

  /** The parent; {@code name} is the second long of a record. */
  public static int parent(final long name) {
    return (short) (name >>> 32);
  }

  /** The right sibling; {@code name} is the second long of a record. */
  public static int rightSibling(final long name) {
    return (short) (name >>> 48);
  }

  /**
   * What a record of this shape has in the list of a page (FMT-262), a bit for each kind of value.
   *
   * @param entries the records of a shape table
   * @param entry the first long of the record
   */
  static int listed(final long[] entries, final int entry) {
    final long name = entries[entry + NAME];
    final long links = entries[entry + LINKS];
    final long counts = entries[entry + COUNTS];
    return ShapeExtension.listed(counts) | bit(RowRecords.PARENT, parent(name) == LISTED) | bit(RowRecords.RIGHT, rightSibling(name) == LISTED)
        | bit(RowRecords.LEFT, leftSibling(links) == LISTED) | bit(RowRecords.FIRST, firstChild(links) == LISTED)
        | bit(RowRecords.LAST, lastChild(links) == LISTED)
        | bit(RowPageLayout.LISTED_CHILDREN, childCount(counts) == COUNT_LISTED)
        | bit(RowPageLayout.LISTED_DESCENDANTS, descendantCount(counts) == COUNT_LISTED);
  }

  private static int bit(final int what, final boolean set) {
    return set
        ? 1 << what
        : 0;
  }

  /** The left sibling; {@code links} is the third long of a record. */
  public static int leftSibling(final long links) {
    return (short) links;
  }

  /** The first child; {@code links} is the third long of a record. */
  public static int firstChild(final long links) {
    return (short) (links >>> 16);
  }

  /** The last child; {@code links} is the third long of a record. */
  public static int lastChild(final long links) {
    return (short) (links >>> 32);
  }

  /** How many records in front of this one in the shape store a hash; {@code links} is the third long of a record. */
  static int hashesInFront(final long links) {
    return (int) (links >>> 48);
  }

  /** How many of the records up to this one store a hash, this one included. */
  static int hashesUpTo(final long[] entries, final int entry) {
    return hashesInFront(entries[entry + LINKS]) + (RowRecordKinds.has(kind(entries[entry]), RowRecordKinds.HASH)
        ? 1
        : 0);
  }

  /** The child count or {@link #COUNT_LISTED}, 0 for a leaf; {@code counts} is the fourth long. */
  public static int childCount(final long counts) {
    return (short) counts;
  }

  /** The descendant count, {@link #COUNT_LISTED} or {@link #COUNT_ABSENT}, 0 for a leaf. */
  public static int descendantCount(final long counts) {
    return (short) (counts >>> 16);
  }
}
