/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.util.Arrays;

/**
 * The memory of a shape table. It only grows: what a {@link ShapeTable} covers is never written
 * again, so tables of several revisions share one store and are read without a lock.
 *
 * <p>
 * Writers of a store hold its monitor. A writer whose table does not end where the store ends takes
 * a copy: somebody else, such as a transaction that was rolled back, has added shapes behind it.
 */
final class ShapeStore {

  private static final int FIRST_SHAPES = 64;
  private static final int FIRST_RECORDS = 512;

  /** {@link ShapeEntry} records of all shapes, one shape behind the other. */
  final long[] entries;
  /** For each shape: its first record above bit 32, its records above bit 16, its values below. */
  final long[] directory;
  /** For each shape its {@link ShapeCodec#hash}. */
  final long[] hashes;
  /** Open addressing by hash: the number of a shape plus 1, 0 for a free slot. */
  final int[] slots;

  /** The shapes and records in the store; guarded by the monitor. */
  int shapes;
  int records;

  private ShapeStore(final int shapes, final int records) {
    entries = new long[records * ShapeEntry.LONGS];
    directory = new long[shapes];
    hashes = new long[shapes];
    slots = new int[2 * shapes];
  }

  static ShapeStore empty() {
    return new ShapeStore(FIRST_SHAPES, FIRST_RECORDS);
  }

  /** A larger store with the first shapes of this one. */
  ShapeStore copy(final int keptShapes, final int neededShapes, final int neededRecords) {
    final int keptRecords = keptShapes == 0
        ? 0
        : endOf(directory[keptShapes - 1]);
    final ShapeStore copy =
        new ShapeStore(roomFor(FIRST_SHAPES, neededShapes), roomFor(FIRST_RECORDS, neededRecords));
    System.arraycopy(entries, 0, copy.entries, 0, keptRecords * ShapeEntry.LONGS);
    System.arraycopy(directory, 0, copy.directory, 0, keptShapes);
    System.arraycopy(hashes, 0, copy.hashes, 0, keptShapes);
    for (int shape = 0; shape < keptShapes; shape++) {
      copy.index(shape);
    }
    copy.shapes = keptShapes;
    copy.records = keptRecords;
    return copy;
  }

  private static int roomFor(final int least, final int needed) {
    return Math.max(least, Integer.highestOneBit(Math.max(1, needed - 1)) << 1);
  }

  boolean hasRoomFor(final int moreShapes, final int moreRecords) {
    return shapes + moreShapes <= directory.length
        && (records + moreRecords) * ShapeEntry.LONGS <= entries.length;
  }

  /** Append a shape that is not in the store; the caller holds the monitor and has made room. */
  void append(final long[] source, final int first, final int shapeRecords, final long hash) {
    final int longs = shapeRecords * ShapeEntry.LONGS;
    System.arraycopy(source, first, entries, records * ShapeEntry.LONGS, longs);
    int values = 0;
    for (int at = first; at < first + longs; at += ShapeEntry.LONGS) {
      if (ShapeEntry.valueClass(source[at]) != ValueClass.NONE) {
        values++;
      }
    }
    directory[shapes] = (long) records << 32 | (long) shapeRecords << 16 | values;
    hashes[shapes] = hash;
    index(shapes);
    records += shapeRecords;
    shapes++;
  }

  private void index(final int shape) {
    int slot = (int) hashes[shape] & slots.length - 1;
    while (slots[slot] != 0) {
      slot = slot + 1 & slots.length - 1;
    }
    slots[slot] = shape + 1;
  }

  /**
   * The number of a shape among the first {@code visible} ones, or -1. Needs no lock when the caller
   * learned of these shapes through a volatile read.
   */
  int find(final long[] source, final int first, final int shapeRecords, final long hash, final int visible) {
    int slot = (int) hash & slots.length - 1;
    for (int stored; (stored = slots[slot]) != 0; slot = slot + 1 & slots.length - 1) {
      final int shape = stored - 1;
      if (shape < visible && hashes[shape] == hash && isEqual(shape, source, first, shapeRecords)) {
        return shape;
      }
    }
    return -1;
  }

  boolean isEqual(final int shape, final long[] source, final int first, final int shapeRecords) {
    final long found = directory[shape];
    final int at = firstLongOf(found);
    final int longs = shapeRecords * ShapeEntry.LONGS;
    return recordsOf(found) == shapeRecords
        && Arrays.equals(entries, at, at + longs, source, first, first + longs);
  }

  static int recordsOf(final long directoryEntry) {
    return (int) directoryEntry >>> 16;
  }

  static int valuesOf(final long directoryEntry) {
    return (int) directoryEntry & 0xFFFF;
  }

  static int firstLongOf(final long directoryEntry) {
    return (int) (directoryEntry >>> 32) * ShapeEntry.LONGS;
  }

  static int endOf(final long directoryEntry) {
    return (int) (directoryEntry >>> 32) + recordsOf(directoryEntry);
  }
}
