/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageLayout;

import java.util.Arrays;

/**
 * The different shapes of one page, in the order in which its rows use them first, before the page is
 * written. The memory is kept between pages.
 */
final class ShapeBatch {

  static final int MAX_SHAPES = PageLayout.SLOT_COUNT;

  /** The number of a shape that the shape table does not have. */
  static final int NEW = -1;

  private static final int SLOTS = 2 * MAX_SHAPES;

  /** {@link ShapeEntry} records: the shapes of the batch and behind them the one being made. Shapes with extensions may need {@link #reserve}. */
  long[] entries = new long[PageLayout.SLOT_COUNT * ShapeEntry.LONGS];
  /** For each shape its first record, in units of one (see {@link ShapeExtension}); the last element is where the next one starts. */
  final int[] firstRecord = new int[MAX_SHAPES + 1];
  /** For each shape its {@link ShapeExtension#size}. */
  final int[] sizes = new int[MAX_SHAPES];
  final long[] hashes = new long[MAX_SHAPES];
  /** The number of each shape in the shape table, or {@link #NEW}. */
  final int[] numbers = new int[MAX_SHAPES];
  /** For each new shape what is left to pay for it. */
  final int[] missing = new int[MAX_SHAPES];
  int size;

  private final int[] slots = new int[SLOTS];

  void clear() {
    // Only the slots in use: a page has a handful of shapes, the array has 2,048 places.
    for (int shape = 0; shape < size; shape++) {
      int slot = (int) hashes[shape] & SLOTS - 1;
      while (slots[slot] != 0) {
        slots[slot] = 0;
        slot = slot + 1 & SLOTS - 1;
      }
    }
    size = 0;
  }

  /** Where the records of the next shape go. */
  int nextLong() {
    return firstRecord[size] * ShapeEntry.LONGS;
  }

  int records(final int shape) {
    return ShapeExtension.records(sizes[shape]);
  }

  /** Make room for so many longs behind {@link #nextLong}. */
  void reserve(final int longs) {
    final int needed = nextLong() + longs;
    if (needed > entries.length) {
      entries = Arrays.copyOf(entries, Math.max(needed, 2 * entries.length));
    }
  }

  /**
   * Take the shape whose records were put at {@link #nextLong}.
   *
   * @param shapeSize as {@link ShapeExtension#size} gives it
   * @return its place in the batch, that of an equal one if there is one
   */
  int add(final int shapeSize) {
    final int first = nextLong();
    final int units = ShapeExtension.units(shapeSize);
    final int longs = units * ShapeEntry.LONGS;
    final long hash = ShapeCodec.hash(entries, first, units);
    int slot = (int) hash & SLOTS - 1;
    for (int stored; (stored = slots[slot]) != 0; slot = slot + 1 & SLOTS - 1) {
      final int shape = stored - 1;
      final int at = firstRecord[shape] * ShapeEntry.LONGS;
      if (hashes[shape] == hash && sizes[shape] == shapeSize
          && Arrays.equals(entries, at, at + longs, entries, first, first + longs)) {
        return shape;
      }
    }
    slots[slot] = size + 1;
    hashes[size] = hash;
    numbers[size] = NEW;
    sizes[size] = shapeSize;
    firstRecord[size + 1] = firstRecord[size] + units;
    return size++;
  }
}
