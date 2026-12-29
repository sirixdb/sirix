/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import static io.sirix.page.row.RowRecordKinds.CONTAINER;
import static io.sirix.page.row.RowRecordKinds.DOCUMENT_ROOT;
import static io.sirix.page.row.RowRecordKinds.OBJECT;
import static io.sirix.page.row.RowRecordKinds.PLAIN;
import static io.sirix.page.row.RowRecordKinds.REMOVED;
import static io.sirix.page.row.RowRecordKinds.SIBLINGS;
import static io.sirix.page.row.RowRecords.FIRST;
import static io.sirix.page.row.RowRecords.LAST;
import static io.sirix.page.row.RowRecords.LEFT;
import static io.sirix.page.row.RowRecords.NO_LINK;
import static io.sirix.page.row.RowRecords.PARENT;
import static io.sirix.page.row.RowRecords.RIGHT;

/** Divides the records of a page into rows and finds the shape of each (FMT-261). */
final class RowSplitter {

  /** So many plain values in a row, and the next one starts a row of its own. */
  private static final int PLAIN_VALUES_TOGETHER = 8;
  private static final int MAX_REMOVED = 64;

  int rows;
  /** The first record of each row, and behind the last row the number of records. */
  final int[] firstRecord = new int[RowPageLayout.MAX_ROWS + 1];
  /** The shape of each row by its place in the batch, which is the order of first use. */
  final int[] shapeOfRow = new int[RowPageLayout.MAX_ROWS];
  /** How many rows in front of a row have its shape. */
  final int[] rankOfRow = new int[RowPageLayout.MAX_ROWS];
  final int[] rowsOfShape = new int[RowPageLayout.MAX_SHAPES];
  final ShapeBatch shapes = new ShapeBatch();

  /** What the rows have and their shapes do not (FMT-262), in ascending order of the keys. */
  int listed;
  final long[] listedKeys = new long[RowPageLayout.MAX_LISTED];
  final long[] listedValues = new long[RowPageLayout.MAX_LISTED];

  void split(final RowRecords records) {
    divide(records);
    shapes.clear();
    listed = 0;
    for (int row = 0; row < rows; row++) {
      final int first = firstRecord[row];
      final int end = firstRecord[row + 1];
      final int known = shapes.size;
      describe(records, first, end);
      final int shape = shapes.add(end - first);
      if (shape == known) {
        rowsOfShape[shape] = 0;
      }
      shapeOfRow[row] = shape;
      rankOfRow[row] = rowsOfShape[shape]++;
    }
  }

  private void divide(final RowRecords records) {
    int plain = 0;
    int removedLeft = 0;
    rows = 0;
    for (int record = 0; record < records.count; record++) {
      final int kind = records.kind[record];
      final boolean behind = record > 0 && records.slot[record] == records.slot[record - 1] + 1;
      if (!RowRecordKinds.has(kind, PLAIN)) {
        plain = 0;
      } else {
        plain = behind
            ? plain + 1
            : 1;
      }
      final boolean removed = kind == REMOVED;
      if (!behind || plain > PLAIN_VALUES_TOGETHER || startsRow(records, record, removed, removedLeft)) {
        firstRecord[rows++] = record;
        if (removed) {
          removedLeft = Integer.highestOneBit(Math.min(MAX_REMOVED, removedFrom(records, record)));
        }
      }
      if (removed) {
        removedLeft--;
      }
    }
    firstRecord[rows] = records.count;
  }

  /** Whether a record that directly follows another one starts a row, runs of plain values aside. */
  private boolean startsRow(final RowRecords records, final int record, final boolean removed, final int removedLeft) {
    final int front = record - 1;
    if (removed || records.kind[front] == REMOVED) {
      return removedLeft == 0 || !removed || records.kind[front] != REMOVED;
    }
    final int kind = records.kind[record];
    if (kind == OBJECT || kind == DOCUMENT_ROOT || records.previousRevision[record] != records.previousRevision[front]
        || records.lastRevision[record] != records.lastRevision[front]) {
      return true;
    }
    final int root = firstRecord[rows - 1];
    final long parent = records.link[PARENT][record];
    // The records of a row lie side by side, so the key says whether the parent is one of them.
    return parent != records.link[PARENT][root]
        && (parent < records.key(root) || parent >= records.key(record));
  }

  private static int removedFrom(final RowRecords records, final int record) {
    int end = record + 1;
    while (end < records.count && records.kind[end] == REMOVED && records.slot[end] == records.slot[end - 1] + 1) {
      end++;
    }
    return end - record;
  }

  /** Put the shape of a row where the next one of the batch goes, and list what it does not say. */
  private void describe(final RowRecords records, final int first, final int end) {
    final long[] entries = shapes.entries;
    int entry = shapes.nextLong();
    int values = 0;
    for (int record = first; record < end; record++, entry += ShapeEntry.LONGS) {
      final int kind = records.kind[record];
      final int fields = RowRecordKinds.fields(kind);
      int parent = ShapeEntry.NONE;
      int right = ShapeEntry.NONE;
      int left = ShapeEntry.NONE;
      if ((fields & SIBLINGS) != 0) {
        if (record == first) {
          parent = ShapeEntry.IN_LANE;
          right = ShapeEntry.IN_LANE;
          left = ShapeEntry.IN_LANE;
        } else {
          parent = link(records, PARENT, record, first, end);
          right = link(records, RIGHT, record, first, end);
          left = link(records, LEFT, record, first, end);
        }
      }
      int firstChild = ShapeEntry.NONE;
      int lastChild = ShapeEntry.NONE;
      int children = 0;
      int descendants = 0;
      if ((fields & CONTAINER) != 0) {
        firstChild = link(records, FIRST, record, first, end);
        lastChild = link(records, LAST, record, first, end);
        children = children(records, record, lastChild);
        descendants = descendants(records, record, end, lastChild);
      }
      final int valueClass = records.valueClass[record];
      entries[entry + ShapeEntry.HEAD] = ShapeEntry.head(kind, valueClass, valueClass == ValueClass.NONE
          ? ShapeEntry.NO_VALUE
          : values++, records.path[record]);
      entries[entry + ShapeEntry.NAME] = ShapeEntry.name(records.name[record], parent, right);
      entries[entry + ShapeEntry.LINKS] = ShapeEntry.links(left, firstChild, lastChild);
      entries[entry + ShapeEntry.COUNTS] = ShapeEntry.counts(children, descendants);
    }
  }

  private int link(final RowRecords records, final int which, final int record, final int first, final int end) {
    final long target = records.link[which][record];
    if (target == NO_LINK) {
      return ShapeEntry.NONE;
    }
    final long root = records.key(first);
    final long own = records.key(record);
    final long distance = target - own;
    if (distance != 0 && (target >= root && target <= root + (end - first)
        || distance >= -ShapeEntry.NEAR && distance <= ShapeEntry.NEAR)) {
      return (int) distance;
    }
    if (which == PARENT) {
      // Its parent is not in the row, so it is that of the root: any other one starts a row.
      return ShapeEntry.AS_ROOT;
    }
    list(records, record, which, distance);
    return ShapeEntry.LISTED;
  }

  private int children(final RowRecords records, final int record, final int lastChild) {
    final long children = records.children[record];
    if (lastChild != ShapeEntry.LISTED && children <= ShapeEntry.MAX_COUNT) {
      return (int) children;
    }
    list(records, record, RowPageLayout.LISTED_CHILDREN, children);
    return ShapeEntry.COUNT_LISTED;
  }

  private int descendants(final RowRecords records, final int record, final int end, final int lastChild) {
    final long descendants = records.descendants[record];
    if (descendants == RowRecords.COUNT_ABSENT) {
      return ShapeEntry.COUNT_ABSENT;
    }
    if (lastChild != ShapeEntry.LISTED && descendants <= Math.max(ShapeEntry.NEAR, end - 1 - record)) {
      return (int) descendants;
    }
    list(records, record, RowPageLayout.LISTED_DESCENDANTS, descendants);
    return ShapeEntry.COUNT_LISTED;
  }

  private void list(final RowRecords records, final int record, final int what, final long value) {
    listedKeys[listed] = (long) records.slot[record] << RowPageLayout.LISTED_SLOT_SHIFT | what;
    listedValues[listed++] = value;
  }
}
