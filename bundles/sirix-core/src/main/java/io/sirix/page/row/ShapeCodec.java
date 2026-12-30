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
 * a run of {@link ShapeEntry} records.
 */
final class ShapeCodec {

  /** A record takes at most this many bytes, its kind and class included. */
  private static final int MAX_RECORD_BYTES = 32;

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

  /** The most bytes that a shape of so many records can take. */
  static int maxBytes(final int records) {
    return VarInt.sizeOfUnsigned(records) + records * MAX_RECORD_BYTES;
  }

  /**
   * Write a shape.
   *
   * @param entries the shapes in memory
   * @param first the first long of the shape
   * @param records the records of the shape
   * @param target has at least {@link #maxBytes} bytes behind {@code offset}
   * @return where the next shape starts in the target
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  static int write(final long[] entries, final int first, final int records, final byte[] target, final int offset) {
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

  /** A hash over every field of a shape. */
  static long hash(final long[] entries, final int first, final int records) {
    long hash = 0x9E37_79B9_7F4A_7C15L;
    for (int at = first, end = first + records * LONGS; at < end; at += 2) {
      final long mixed = (entries[at] ^ hash) * 0x9FB2_1C65_1E98_DF25L;
      hash = (Long.rotateLeft(mixed, 29) ^ entries[at + 1]) * 0xD6E8_FEB8_6659_FD93L;
    }
    // Twice, because the low bits say where to look and the last field has met one product only.
    hash = (hash ^ hash >>> 32) * 0x9FB2_1C65_1E98_DF25L;
    return hash ^ hash >>> 32;
  }
}
