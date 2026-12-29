/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

/**
 * The shapes of the pages that a transaction has written into its spill file (FMT-265). They begin with those
 * of the shape table and go on with numbers of their own, because a page that is spilled can still be replaced and must
 * leave nothing in the table. A page gets the numbers of the table when the commit copies it.
 * <p>
 * Threads that encode add shapes at the same time; the numbers are exchanged by the thread that commits.
 */
public final class SpilledShapes {

  private final ShapeAppender spilled;
  /** So many shapes have the same number in the table. */
  private final int shared;
  /** For each other shape its number in the table plus 1, once it is known. */
  private int[] numbers = new int[0];

  /** Begin with the shapes that the table has now. */
  public SpilledShapes(final ShapeTable table) {
    spilled = new ShapeAppender(table);
    shared = table.size();
  }

  /** Takes the shapes of pages that are spilled. */
  public ShapeAppender appender() {
    return spilled;
  }

  /**
   * Put the numbers of the table into a body that has those of the spill file.
   *
   * @param image has a body that was made with {@link #appender}
   * @param bodyAt where it starts
   * @param table the shape table of the transaction, which has at least the shapes that it had at the beginning
   * @return {@code false} if the table does not have all shapes; the body is unchanged then
   */
  public boolean renumber(final MemorySegment image, final long bodyAt, final ShapeAppender table) {
    final int shapes = RowPageLayout.shapesOf(image.get(LE.LONG, bodyAt));
    final long first = bodyAt + RowPageLayout.HEADER_BYTES;
    boolean changed = false;
    for (int shape = 0; shape < shapes; shape++) {
      final int own = number(image, first + (long) shape * RowPageLayout.SHAPE_NUMBER_BYTES);
      final int number = numberInTable(own, table);
      if (number < 0) {
        return false;
      }
      changed |= number != own;
    }
    if (changed) {
      for (int shape = 0; shape < shapes; shape++) {
        final long at = first + (long) shape * RowPageLayout.SHAPE_NUMBER_BYTES;
        setNumber(image, at, numberInTable(number(image, at), table));
      }
    }
    return true;
  }

  /** The number that a shape of the spill file has in the table, or -1. */
  private int numberInTable(final int own, final ShapeAppender table) {
    if (own < shared) {
      return own;
    }
    final int at = own - shared;
    if (at >= numbers.length) {
      numbers = Arrays.copyOf(numbers, Math.max(at + 1, 2 * numbers.length));
    }
    if (numbers[at] == 0) {
      // A shape that is missing now may be added by a later page, so only a number is remembered.
      numbers[at] = table.numberOf(spilled, own) + 1;
    }
    return numbers[at] - 1;
  }

  private static int number(final MemorySegment image, final long at) {
    return image.get(ValueLayout.JAVA_BYTE, at) & 0xFF | (image.get(ValueLayout.JAVA_BYTE, at + 1) & 0xFF) << 8
        | (image.get(ValueLayout.JAVA_BYTE, at + 2) & 0xFF) << 16;
  }

  private static void setNumber(final MemorySegment image, final long at, final int number) {
    image.set(ValueLayout.JAVA_BYTE, at, (byte) number);
    image.set(ValueLayout.JAVA_BYTE, at + 1, (byte) (number >>> 8));
    image.set(ValueLayout.JAVA_BYTE, at + 2, (byte) (number >>> 16));
  }
}
