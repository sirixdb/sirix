/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.pax.VarInt;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

/**
 * Reads the shapes of a segment of the shape table one after the other and refuses what no writer
 * gives (FMT-266, FMT-268).
 */
public final class ShapeReader {

  /** Begins the messages about a damaged record. */
  private static final String RECORD_OF_KIND = "a record of kind ";

  private static final int MAX_DISTANCE_CODE = 2 * ShapeEntry.MAX_COUNT + ShapeCodec.STORED_DISTANCE;
  private static final long MAX_INT_CODE = 0xFFFF_FFFFL;
  private static final int MAX_REMOVED = 64;

  private static final String NAMESPACES = "number of namespaces";
  private static final String ATTRIBUTES = "number of attributes";

  /** A record has less: its kind, its class and at most eleven numbers of five bytes. The keys of an element are not counted. */
  private static final int RECORD_BYTES = 64;

  /** Five groups of seven bits hold every number of a shape. */
  private static final int MAX_VARINT_BITS = 35;
  private static final int WINDOW_BYTES = 1 << 12;
  private static final int FIRST_RECORDS = 128;

  private final MemorySegment bytes;
  private final int length;
  /** A piece of the bytes, because reading an array costs less than reading memory outside of the heap. */
  private final byte[] window;
  private int windowAt;
  private int windowEnd;
  private int position;
  private int pieces;

  private long[] entries = {};
  /** The next free long behind the records, and how many namespaces and attributes the shape has. */
  private int endOfLongs;
  private int keys;

  ShapeReader(final MemorySegment bytes) {
    this.bytes = bytes;
    this.length = Math.toIntExact(bytes.byteSize());
    this.window = new byte[Math.min(length, WINDOW_BYTES)];
  }

  /**
   * Check the shapes of a page by themselves.
   *
   * @throws IllegalStateException if the bytes are not exactly so many shapes
   */
  public static void requireShapes(final MemorySegment bytes, final int shapes) {
    final ShapeReader reader = new ShapeReader(bytes);
    for (int shape = 0; shape < shapes; shape++) {
      reader.next();
    }
    reader.requireEnd(shapes);
  }

  void requireEnd(final int shapes) {
    if (position != length) {
      throw damage("Trailing bytes behind the last of " + shapes + " shapes");
    }
  }

  /** The shape that {@link #next} read, from the first long on. The next call may take another array. */
  long[] entries() {
    return entries;
  }

  /**
   * Read the next shape.
   *
   * @return its records and what stands behind them, as {@link ShapeExtension#size} gives it
   * @throws IllegalStateException if the bytes are no shape
   */
  int next() {
    final int records = records();
    if (entries.length < records * ShapeEntry.LONGS) {
      // The shapes of a table are often of nearly the same length.
      final int room = entries.length == 0
          ? Math.max(FIRST_RECORDS, records + (records >>> 3))
          : 2 * records;
      entries = new long[Math.min(ShapeEntry.MAX_COUNT, room) * ShapeEntry.LONGS];
    }
    endOfLongs = records * ShapeEntry.LONGS;
    keys = 0;
    int values = 0;
    for (int recordIndex = 0; recordIndex < records; recordIndex++) {
      final int kind = octet();
      final int fields = RowRecordKinds.fields(kind);
      requireKindFits(kind, fields, recordIndex, records);
      int valueClass = ValueClass.NONE;
      if ((fields & RowRecordKinds.VALUE) != 0) {
        valueClass = octet();
        requireKnownClass(valueClass);
        if (!RowRecordKinds.allows(kind, valueClass)) {
          throw damage(RECORD_OF_KIND + kind + " with value class " + valueClass);
        }
      }
      readFields(recordIndex, records, kind, fields, valueClass, valueClass == ValueClass.NONE
          ? ShapeEntry.NO_VALUE
          : values++);
    }
    return ShapeExtension.size(records, endOfLongs - records * ShapeEntry.LONGS);
  }

  private int records() {
    final int records = (int) unsigned("number of records", ShapeEntry.MAX_COUNT);
    if (records == 0 || records > length - position) {
      throw damage("a shape of " + records + " records in " + (length - position) + " bytes");
    }
    return records;
  }

  /**
   * Go behind the next shape. Its fields are not checked: only their number is, by which its end is found. Whoever needs the shape reads it.
   *
   * @throws IllegalStateException if it is not found where the shape ends
   */
  void readOver() {
    final int records = records();
    for (int recordIndex = 0; recordIndex < records; recordIndex++) {
      if ((windowEnd - position) / RECORD_BYTES == 0 && windowEnd != length) {
        fill();
      }
      final int end = windowEnd - windowAt;
      int at = position - windowAt;
      if (at == end) {
        throw damage("the last shape is cut");
      }
      final int kind = window[at++] & 0xFF;
      int varints = RowRecordKinds.varintsInShape(kind);
      if (varints < 0) {
        throw damage(RECORD_OF_KIND + kind);
      }
      if (recordIndex == 0) {
        varints -= RowRecordKinds.linksOfRoot(kind);
      }
      while (varints > 0) {
        if (at == end) {
          throw damage("the end of a record is not found");
        }
        // The last byte of a varint is the one without the highest bit.
        varints -= ~window[at++] >>> Integer.SIZE - 1;
      }
      position = windowAt + at;
      if (kind == RowRecordKinds.ELEMENT) {
        readOverKeys();
      }
    }
  }

  private void readOverKeys() {
    int left = (int) (unsigned(NAMESPACES, ShapeExtension.MAX_KEYS) + unsigned(ATTRIBUTES, ShapeExtension.MAX_KEYS));
    while (left > 0) {
      left -= octet() < 0x80
          ? 1
          : 0;
    }
  }

  private void requireKindFits(final int kind, final int fields, final int recordIndex, final int records) {
    if (fields == 0) {
      throw damage(RECORD_OF_KIND + kind);
    }
    if (recordIndex > 0 && (fields & RowRecordKinds.STARTS_ROW) != 0) {
      throw damage(RECORD_OF_KIND + kind + " that does not start its row");
    }
    final boolean removed = kind == RowRecordKinds.REMOVED;
    if (recordIndex > 0 && removed != (ShapeEntry.kind(entries[0]) == RowRecordKinds.REMOVED)) {
      throw damage("removed markers and records in one row");
    }
    if (removed && (records > MAX_REMOVED || Integer.bitCount(records) != 1)) {
      throw damage("a row of " + records + " removed markers");
    }
  }

  private void requireKnownClass(final int valueClass) {
    try {
      ValueClass.requireKnown(valueClass);
    } catch (final IllegalStateException unknown) {
      throw damage(String.valueOf(unknown.getMessage()));
    }
  }

  private void readFields(final int recordIndex, final int records, final int kind, final int fields,
      final int valueClass, final int valueIndex) {
    int parent = ShapeEntry.NONE;
    int right = ShapeEntry.NONE;
    int left = ShapeEntry.NONE;
    if ((fields & RowRecordKinds.SIBLINGS) != 0) {
      if (recordIndex == 0) {
        parent = ShapeEntry.IN_LANE;
        right = ShapeEntry.IN_LANE;
        left = ShapeEntry.IN_LANE;
      } else {
        parent = link(recordIndex, records, true);
        right = link(recordIndex, records, false);
        left = link(recordIndex, records, false);
      }
    } else if ((fields & RowRecordKinds.PARENT_ONLY) != 0) {
      parent = recordIndex == 0
          ? ShapeEntry.IN_LANE
          : link(recordIndex, records, true);
    }
    int first = ShapeEntry.NONE;
    int last = ShapeEntry.NONE;
    final boolean container = (fields & RowRecordKinds.CONTAINER) != 0;
    if (container) {
      first = link(recordIndex, records, false);
      last = link(recordIndex, records, false);
    }
    final int name = (fields & RowRecordKinds.NAME) != 0
        ? integer("name key")
        : 0;
    final int path = (fields & RowRecordKinds.PATH) != 0
        ? integer("path node key")
        : (fields & RowRecordKinds.PATH_OF_PARENT) != 0
            ? pathInFront(recordIndex, parent)
            : 0;
    int children = 0;
    int descendants = 0;
    if (container) {
      children = (int) unsigned("child count", ShapeEntry.MAX_COUNT + ShapeCodec.STORED_CHILDREN)
          - ShapeCodec.STORED_CHILDREN;
      if (children != ShapeEntry.COUNT_LISTED && last == ShapeEntry.LISTED) {
        throw damage("a child count in the shape of a record whose last child is listed");
      }
      descendants = descendants(Math.max(ShapeEntry.NEAR, records - 1 - recordIndex));
      if (descendants >= 0 && last == ShapeEntry.LISTED) {
        throw damage("a descendant count in the shape of a record whose last child is listed");
      }
    }
    final int at = recordIndex * ShapeEntry.LONGS;
    entries[at + ShapeEntry.HEAD] = ShapeEntry.head(kind, valueClass, valueIndex, path);
    entries[at + ShapeEntry.NAME] = ShapeEntry.name(name, parent, right);
    entries[at + ShapeEntry.LINKS] = ShapeEntry.links(left, first, last, recordIndex == 0
        ? 0
        : ShapeEntry.hashesUpTo(entries, at - ShapeEntry.LONGS));
    entries[at + ShapeEntry.COUNTS] = ShapeEntry.counts(children, descendants);
    if ((fields & RowRecordKinds.QUALIFIED) != 0) {
      readExtension(recordIndex, records, fields);
    }
  }

  /** The path of the parent if it is a record of the shape in front, or 0. The marks of a link lead in front of the first record. */
  private int pathInFront(final int recordIndex, final int parent) {
    final int front = recordIndex + parent;
    return front < 0 || parent > 0
        ? 0
        : ShapeEntry.pathNodeKey(entries[front * ShapeEntry.LONGS + ShapeEntry.HEAD]);
  }

  private void readExtension(final int recordIndex, final int records, final int fields) {
    final int prefixKey = integer("prefix key");
    final int uriKey = integer("URI key");
    int namespaces = 0;
    int attributes = 0;
    if ((fields & RowRecordKinds.KEYS) != 0) {
      namespaces = (int) unsigned(NAMESPACES, ShapeExtension.MAX_KEYS - keys);
      keys += namespaces;
      attributes = (int) unsigned(ATTRIBUTES, ShapeExtension.MAX_KEYS - keys);
      keys += attributes;
    }
    final int end = endOfLongs + ShapeExtension.longs(prefixKey, uriKey, namespaces + attributes);
    // The longs up to the end of the last unit are part of the shape, and 0.
    final int room = end + ShapeEntry.LONGS;
    if (room > entries.length) {
      entries = Arrays.copyOf(entries, Math.max(room, 2 * entries.length));
    }
    Arrays.fill(entries, end, room, 0);
    final int entry = recordIndex * ShapeEntry.LONGS;
    ShapeExtension.write(entries, entry, endOfLongs, prefixKey, uriKey, namespaces, attributes);
    endOfLongs = end;
    for (int index = 0; index < namespaces + attributes; index++) {
      final int key = link(recordIndex, records, false);
      if (key == ShapeEntry.NONE) {
        throw damage("a namespace or an attribute without a key");
      }
      ShapeExtension.writeKey(entries, entry, index, key);
    }
  }

  private int descendants(final int most) {
    final int code = (int) unsigned("descendant count", (long) most + ShapeCodec.STORED_DESCENDANTS);
    return switch (code) {
      case ShapeCodec.STORED_COUNT_LISTED -> ShapeEntry.COUNT_LISTED;
      case ShapeCodec.STORED_COUNT_ABSENT -> ShapeEntry.COUNT_ABSENT;
      default -> code - ShapeCodec.STORED_DESCENDANTS;
    };
  }

  private int link(final int recordIndex, final int records, final boolean parent) {
    final int code = (int) unsigned("link", MAX_DISTANCE_CODE);
    if (code == ShapeCodec.STORED_NONE) {
      return ShapeEntry.NONE;
    }
    if (code == ShapeCodec.STORED_LISTED) {
      return ShapeEntry.LISTED;
    }
    if (code == ShapeCodec.STORED_AS_ROOT) {
      if (parent) {
        return ShapeEntry.AS_ROOT;
      }
      throw damage("a sibling or child marked as the parent of the root");
    }
    final int distance = (int) VarInt.zigZagDecode((long) code - ShapeCodec.STORED_DISTANCE);
    final int target = recordIndex + distance;
    if ((target < 0 || target > records) && Math.abs(distance) > ShapeEntry.NEAR) {
      throw damage("a link from record " + recordIndex + " of " + records + " over " + distance + " node keys");
    }
    return distance;
  }

  private int integer(final String field) {
    return (int) VarInt.zigZagDecode(unsigned(field, MAX_INT_CODE));
  }

  private int octet() {
    if (position == windowEnd) {
      fill();
    }
    return window[position++ - windowAt] & 0xFF;
  }

  private void fill() {
    if (position == length) {
      throw damage("the last shape is cut");
    }
    pieces++;
    windowAt = position;
    windowEnd = Math.min(length, position + window.length);
    MemorySegment.copy(bytes, ValueLayout.JAVA_BYTE, windowAt, window, 0, windowEnd - windowAt);
  }

  /** Read on at the start of a shape that was read before, or behind the last of those. */
  void moveTo(final int start) {
    if (start != position) {
      position = start;
      // The next byte is read into the window.
      windowEnd = start;
    }
  }

  /** How often a piece of the bytes was copied to the heap. */
  int pieces() {
    return pieces;
  }

  /** How many bytes are read. */
  int position() {
    return position;
  }

  private long unsigned(final String field, final long limit) {
    long value = 0;
    int shift = 0;
    int octet;
    do {
      octet = octet();
      value |= (octet & 0x7FL) << shift;
      shift += 7;
    } while (octet >= 0x80 && shift < MAX_VARINT_BITS);
    if (octet >= 0x80 || octet == 0 && shift > 7) {
      throw damage("its " + field + " is not a varint of minimal length");
    }
    if (value > limit) {
      throw damage("its " + field + " is stored as " + value + ", the limit is " + limit);
    }
    return value;
  }

  private IllegalStateException damage(final String what) {
    return new IllegalStateException("Damaged shape table: byte " + position + " of the shapes: " + what);
  }
}
