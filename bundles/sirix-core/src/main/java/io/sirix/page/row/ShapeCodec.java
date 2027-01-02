/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.pax.VarInt;

import static io.sirix.page.row.ShapeEntry.COUNTS;
import static io.sirix.page.row.ShapeEntry.HEAD;
import static io.sirix.page.row.ShapeEntry.LINKS;
import static io.sirix.page.row.ShapeEntry.LONGS;

/**
 * The stored form of a shape (FMT-266) and what two equal shapes have in common. A shape in memory is
 * a run of {@link ShapeEntry} records, with its {@link ShapeExtension} if it has one.
 */
final class ShapeCodec {

  /** A record takes at most this many bytes, its kind and class included, and the absence of whatever can stand behind the records. */
  private static final int MAX_RECORD_BYTES = 32;
  /** A long behind the records has two numbers of five bytes or four of two. */
  private static final int MAX_BYTES_BEHIND = 10 * LONGS;

  /** Stored links: the marks in front, then the zigzag form of the distance. */
  static final int STORED_NONE = 0;
  static final int STORED_LISTED = 1;
  static final int STORED_AS_ROOT = 2;
  static final int STORED_DISTANCE = 2;

  static final int STORED_COUNT_LISTED = 0;
  static final int STORED_CHILDREN = 1;
  static final int STORED_COUNT_ABSENT = 1;
  static final int STORED_DESCENDANTS = 2;

  private ShapeCodec() {}

  /** The most bytes that a shape of a {@link ShapeExtension#size} can take. */
  static int maxBytes(final int size) {
    final int records = ShapeExtension.records(size);
    return VarInt.sizeOfUnsigned(records) + records * MAX_RECORD_BYTES
        + ShapeExtension.unitsBehind(size) * MAX_BYTES_BEHIND;
  }

  /**
   * Write a shape.
   *
   * @param entries the shapes in memory
   * @param first the first long of the shape
   * @param size the records of the shape and what stands behind them, as {@link ShapeExtension#size} gives it
   * @param target has at least {@link #maxBytes} bytes behind {@code offset}
   * @return where the next shape starts in the target
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  static int write(final long[] entries, final int first, final int size, final byte[] target, final int offset) {
    final int records = ShapeExtension.records(size);
    int at = VarInt.writeUnsigned(target, offset, records);
    for (int recordIndex = 0, entry = first; recordIndex < records; recordIndex++, entry += LONGS) {
      final long head = entries[entry + HEAD];
      final int kind = ShapeEntry.kind(head);
      final int fields = RowRecordKinds.fields(kind);
      target[at++] = (byte) kind;
      if ((fields & RowRecordKinds.VALUE) != 0) {
        target[at++] = (byte) ShapeEntry.valueClass(head);
      }
      final long name = entries[entry + ShapeEntry.NAME];
      final long links = entries[entry + LINKS];
      if (recordIndex > 0 && (fields & RowRecordKinds.SIBLINGS) != 0) {
        at = writeLink(target, at, ShapeEntry.parent(name));
        at = writeLink(target, at, ShapeEntry.rightSibling(name));
        at = writeLink(target, at, ShapeEntry.leftSibling(links));
      }
      if (recordIndex > 0 && (fields & RowRecordKinds.PARENT_ONLY) != 0) {
        at = writeLink(target, at, ShapeEntry.parent(name));
      }
      final boolean container = (fields & RowRecordKinds.CONTAINER) != 0;
      if (container) {
        at = writeLink(target, at, ShapeEntry.firstChild(links));
        at = writeLink(target, at, ShapeEntry.lastChild(links));
      }
      if ((fields & RowRecordKinds.NAME) != 0) {
        at = VarInt.writeSigned(target, at, ShapeEntry.nameKey(name));
      }
      if ((fields & RowRecordKinds.PATH) != 0) {
        at = VarInt.writeSigned(target, at, ShapeEntry.pathNodeKey(head));
      }
      if (container) {
        final long counts = entries[entry + COUNTS];
        at = VarInt.writeUnsigned(target, at, (long) ShapeEntry.childCount(counts) + STORED_CHILDREN);
        final int descendants = ShapeEntry.descendantCount(counts);
        at = VarInt.writeUnsigned(target, at, descendants == ShapeEntry.COUNT_LISTED
            ? STORED_COUNT_LISTED
            : descendants == ShapeEntry.COUNT_ABSENT
                ? STORED_COUNT_ABSENT
                : descendants + STORED_DESCENDANTS);
      }
      if ((fields & RowRecordKinds.QUALIFIED) != 0) {
        at = writeExtension(entries, entry, fields, target, at);
      }
    }
    return at;
  }

  private static int writeExtension(final long[] entries, final int entry, final int fields, final byte[] target,
      final int offset) {
    int at = VarInt.writeSigned(target, offset, ShapeExtension.prefixKey(entries, entry));
    at = VarInt.writeSigned(target, at, ShapeExtension.uriKey(entries, entry));
    if ((fields & RowRecordKinds.KEYS) != 0) {
      final int namespaces = ShapeExtension.namespaces(entries, entry);
      final int attributes = ShapeExtension.attributes(entries, entry);
      at = VarInt.writeUnsigned(target, at, namespaces);
      at = VarInt.writeUnsigned(target, at, attributes);
      for (int index = 0; index < namespaces + attributes; index++) {
        at = writeLink(target, at, ShapeExtension.key(entries, entry, index));
      }
    }
    return at;
  }

  private static int writeLink(final byte[] target, final int offset, final int link) {
    final long stored = switch (link) {
      case ShapeEntry.NONE -> STORED_NONE;
      case ShapeEntry.LISTED -> STORED_LISTED;
      case ShapeEntry.AS_ROOT -> STORED_AS_ROOT;
      default -> VarInt.zigZagEncode(link) + STORED_DISTANCE;
    };
    return VarInt.writeUnsigned(target, offset, stored);
  }

  /** A hash over every field of a shape that takes so many units. */
  static long hash(final long[] entries, final int first, final int units) {
    long hash = 0x9E37_79B9_7F4A_7C15L;
    for (int at = first, end = first + units * LONGS; at < end; at += 2) {
      final long mixed = (entries[at] ^ hash) * 0x9FB2_1C65_1E98_DF25L;
      hash = (Long.rotateLeft(mixed, 29) ^ entries[at + 1]) * 0xD6E8_FEB8_6659_FD93L;
    }
    // Twice, because the low bits say where to look and the last field has met one product only.
    hash = (hash ^ hash >>> 32) * 0x9FB2_1C65_1E98_DF25L;
    return hash ^ hash >>> 32;
  }
}
