/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

/**
 * What a record of XML has in a shape beside its {@link ShapeEntry}: the keys of the prefix and of the URI of its name, and for an element
 * the keys of its namespaces and attributes (FMT-261). These longs stand behind the last record of the shape, in the order of the records.
 * A record without any of it, as every one of JSON, has nothing there, and the upper half of its {@link ShapeEntry#COUNTS} is 0.
 *
 * <pre>
 *                            63            48 47           32 31          16 15         0
 * upper half of COUNTS       -- (from bit 51) | what (3)      | distance to the extension in longs
 * names, if it has them      URI key                          | prefix key
 * keys, if it has them       second key      | first key     | attributes    | namespaces
 *                            sixth key       | fifth key     | fourth key    | third key
 * </pre>
 *
 * <p>
 * The number of records of a shape and that of the longs behind them, in fours, go together as the <em>size</em> of a shape: for a shape of JSON
 * it is the number of records.
 */
public final class ShapeExtension {

  /** The key of the prefix or of the URI of a name without one. */
  public static final int NO_NAME = -1;

  /** The elements of one page name at most so many namespaces and attributes, so that what stands behind the records of a shape can be counted. */
  static final int MAX_KEYS = 8_000;

  private static final int WHERE_SHIFT = 32;
  private static final int WHERE_MASK = 0xFFFF;
  private static final long HAS_NAMES = 1L << 48;
  private static final long HAS_KEYS = 1L << 49;
  private static final int LISTED_SHIFT = 50;

  private static final int BLOCKS_SHIFT = 11;
  private static final int RECORDS_MASK = (1 << BLOCKS_SHIFT) - 1;
  /** In front of the keys are their two numbers. */
  private static final int NUMBERS = 2;
  private static final int PARTS = Long.BYTES / Short.BYTES;

  private ShapeExtension() {}

  // ==================== SIZE OF A SHAPE ====================

  /** The size of a shape with so many records and so many longs behind them. */
  static int size(final int records, final int longs) {
    return sizeOfUnits(records, (longs + ShapeEntry.LONGS - 1) / ShapeEntry.LONGS);
  }

  static int sizeOfUnits(final int records, final int unitsBehind) {
    return records | unitsBehind << BLOCKS_SHIFT;
  }

  static int records(final int size) {
    return size & RECORDS_MASK;
  }

  /** What the shape takes in memory, in units of a record. */
  static int units(final int size) {
    return (size & RECORDS_MASK) + (size >>> BLOCKS_SHIFT);
  }

  /** The units behind the records. */
  static int unitsBehind(final int size) {
    return size >>> BLOCKS_SHIFT;
  }

  /** The size of a shape of which only the number of records is known. This looks at every record. */
  static int sizeOf(final long[] entries, final int first, final int records) {
    int end = 0;
    for (int recordIndex = 0; recordIndex < records; recordIndex++) {
      final int entry = first + recordIndex * ShapeEntry.LONGS;
      final int longs = longs(prefixKey(entries, entry), uriKey(entries, entry),
          namespaces(entries, entry) + attributes(entries, entry));
      if (longs != 0) {
        end = entry + where(entries[entry + ShapeEntry.COUNTS]) + longs - first - records * ShapeEntry.LONGS;
      }
    }
    return size(records, end);
  }

  // ==================== WRITING ====================

  /** How many longs a record needs. */
  static int longs(final int prefixKey, final int uriKey, final int keys) {
    return (hasNames(prefixKey, uriKey)
        ? 1
        : 0) + (keys == 0
            ? 0
            : (NUMBERS + keys + PARTS - 1) / PARTS);
  }

  private static boolean hasNames(final int prefixKey, final int uriKey) {
    return (prefixKey & uriKey) != NO_NAME;
  }

  /**
   * Say where the extension of a record is, and write all of it but the keys.
   *
   * @param entry the first long of the record
   * @param at where its extension goes; there is room for {@link #longs} of it, which this clears
   */
  static void write(final long[] entries, final int entry, final int at, final int prefixKey, final int uriKey, final int namespaces,
      final int attributes) {
    long what = 0;
    int next = at;
    if (hasNames(prefixKey, uriKey)) {
      what |= HAS_NAMES;
      entries[next++] = prefixKey & 0xFFFF_FFFFL | (long) uriKey << Integer.SIZE;
    }
    if (namespaces + attributes > 0) {
      what |= HAS_KEYS;
      for (int i = next + (NUMBERS + namespaces + attributes - 1) / PARTS; i > next; i--) {
        entries[i] = 0;
      }
      entries[next] = namespaces | (long) attributes << Short.SIZE;
    }
    if (what != 0) {
      entries[entry + ShapeEntry.COUNTS] |= what | (long) (at - entry) << WHERE_SHIFT;
    }
  }

  /** Write one key, those of the namespaces first: a distance, or {@link ShapeEntry#LISTED}. */
  static void writeKey(final long[] entries, final int entry, final int index, final int key) {
    final int part = NUMBERS + index;
    entries[keysAt(entries, entry) + part / PARTS] |= (key & 0xFFFFL) << (part & PARTS - 1) * Short.SIZE;
    if (key == ShapeEntry.LISTED) {
      entries[entry + ShapeEntry.COUNTS] |= 1L << LISTED_SHIFT;
    }
  }

  // ==================== READING ====================

  /** The key of the prefix of a name, {@link #NO_NAME} if it has none. */
  static int prefixKey(final long[] entries, final int entry) {
    final long counts = entries[entry + ShapeEntry.COUNTS];
    return (counts & HAS_NAMES) == 0
        ? NO_NAME
        : (int) entries[entry + where(counts)];
  }

  /** The key of the URI of a name, {@link #NO_NAME} if it has none. */
  static int uriKey(final long[] entries, final int entry) {
    final long counts = entries[entry + ShapeEntry.COUNTS];
    return (counts & HAS_NAMES) == 0
        ? NO_NAME
        : (int) (entries[entry + where(counts)] >>> Integer.SIZE);
  }

  /** The number of namespaces of an element. */
  static int namespaces(final long[] entries, final int entry) {
    return (entries[entry + ShapeEntry.COUNTS] & HAS_KEYS) == 0
        ? 0
        : (int) entries[keysAt(entries, entry)] & WHERE_MASK;
  }

  /** The number of attributes of an element. */
  static int attributes(final long[] entries, final int entry) {
    return (entries[entry + ShapeEntry.COUNTS] & HAS_KEYS) == 0
        ? 0
        : (int) entries[keysAt(entries, entry)] >>> Short.SIZE;
  }

  /** One of the keys, those of the namespaces first: a distance, or {@link ShapeEntry#LISTED}. */
  static int key(final long[] entries, final int entry, final int index) {
    final int part = NUMBERS + index;
    return (short) (entries[keysAt(entries, entry) + part / PARTS] >>> (part & PARTS - 1) * Short.SIZE);
  }

  /** Whether one of the keys is listed, as the bit {@link RowPageLayout#LISTED_KEY}; {@code counts} is the fourth long of the record. */
  static int listed(final long counts) {
    return (int) (counts >>> LISTED_SHIFT) << RowPageLayout.LISTED_KEY;
  }

  /** Whether a record has an extension; {@code counts} is its fourth long. */
  static boolean isThere(final long counts) {
    return counts >>> WHERE_SHIFT != 0;
  }

  private static int where(final long counts) {
    return (int) (counts >>> WHERE_SHIFT) & WHERE_MASK;
  }

  private static int keysAt(final long[] entries, final int entry) {
    final long counts = entries[entry + ShapeEntry.COUNTS];
    return entry + where(counts) + (int) (counts >>> 48 & 1);
  }
}
