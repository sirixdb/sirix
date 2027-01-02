/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import static io.sirix.page.row.RowRecordKinds.CONTAINER;
import static io.sirix.page.row.RowRecordKinds.ELEMENT;
import static io.sirix.page.row.RowRecordKinds.HASH;
import static io.sirix.page.row.RowRecordKinds.KEYS;
import static io.sirix.page.row.RowRecordKinds.ONLY_XML;
import static io.sirix.page.row.RowRecordKinds.PARENT_ONLY;
import static io.sirix.page.row.RowRecordKinds.PATH_OF_PARENT;
import static io.sirix.page.row.RowRecordKinds.PLAIN;
import static io.sirix.page.row.RowRecordKinds.QUALIFIED;
import static io.sirix.page.row.RowRecordKinds.REMOVED;
import static io.sirix.page.row.RowRecordKinds.SIBLINGS;
import static io.sirix.page.row.RowRecordKinds.STARTS_ROW;
import static io.sirix.page.row.RowRecords.FIRST;
import static io.sirix.page.row.RowRecords.LAST;
import static io.sirix.page.row.RowRecords.LEFT;
import static io.sirix.page.row.RowRecords.NO_LINK;
import static io.sirix.page.row.RowRecords.PARENT;
import static io.sirix.page.row.RowRecords.RIGHT;

import java.util.Arrays;

/** Divides the records of a page into rows and finds the shape of each (FMT-261). */
final class RowSplitter {

  /** So many plain values in a row, and the next one starts a row of its own. */
  private static final int PLAIN_VALUES_TOGETHER = 8;
  private static final int MAX_REMOVED = 64;
  /** So many elements of one path in a row, and the next one starts a row of its own. */
  private static final int ELEMENTS_TOGETHER = 4;

  int rows;
  /** The first record of each row, and behind the last row the number of records. */
  final int[] firstRecord = new int[RowPageLayout.MAX_ROWS + 1];
  /** The shape of each row by its place in the batch, which is the order of first use. */
  final int[] shapeOfRow = new int[RowPageLayout.MAX_ROWS];
  /** How many rows in front of a row have its shape. */
  final int[] rankOfRow = new int[RowPageLayout.MAX_ROWS];
  final int[] rowsOfShape = new int[RowPageLayout.MAX_SHAPES];
  final ShapeBatch shapes = new ShapeBatch();
  private final PathCounts pathsOfRow = new PathCounts();
  final RowLabelEncoder labels = new RowLabelEncoder();

  /** What the rows have and their shapes do not (FMT-262), in ascending order of the keys. */
  int listed;
  final long[] listedKeys = new long[RowPageLayout.MAX_LISTED];
  final long[] listedValues = new long[RowPageLayout.MAX_LISTED];

  /**
   * Divide the records that were read so far, to look at the first rows with {@link #hasShapeInFront}.
   *
   * @return how many rows have ended. The last one has not if the page has more records
   */
  int startProbe(final RowRecords records) {
    start(records);
    return records.hasMore()
        ? rows - 1
        : rows;
  }

  /** Take the shape of the next row, and say whether a row in front of it has the same; else it is the last of the batch. */
  boolean hasShapeInFront(final RowRecords records, final int row) {
    final int known = shapes.size;
    final int first = firstRecord[row];
    final int end = firstRecord[row + 1];
    return shapes.add(describe(records, first, end)) < known;
  }

  private void start(final RowRecords records) {
    divide(records);
    shapes.clear();
    listed = 0;
  }

  void split(final RowRecords records) {
    start(records);
    for (int row = 0; row < rows; row++) {
      final int first = firstRecord[row];
      final int end = firstRecord[row + 1];
      final int known = shapes.size;
      final int shape = shapes.add(describe(records, first, end));
      if (shape == known) {
        rowsOfShape[shape] = 0;
      }
      shapeOfRow[row] = shape;
      rankOfRow[row] = rowsOfShape[shape]++;
    }
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void divide(final RowRecords records) {
    int plain = 0;
    int removedLeft = 0;
    rows = 0;
    final boolean labelled = records.anyLabel != 0;
    if (labelled) {
      labels.start(records.labelStep);
    }
    for (int recordIndex = 0; recordIndex < records.count; recordIndex++) {
      final int kind = records.kind[recordIndex];
      final boolean behind = recordIndex > 0 && records.slot[recordIndex] == records.slot[recordIndex - 1] + 1;
      if (!RowRecordKinds.has(kind, PLAIN)) {
        plain = 0;
      } else {
        plain = behind
            ? plain + 1
            : 1;
      }
      final boolean removed = kind == REMOVED;
      if (!behind || plain > PLAIN_VALUES_TOGETHER || startsRow(records, recordIndex, removed, removedLeft)
          || labelled && !labels.follows(records, recordIndex, firstRecord[rows - 1])) {
        if (labelled) {
          labels.startRow(records, recordIndex, rows);
        }
        firstRecord[rows++] = recordIndex;
        if (removed) {
          removedLeft = Integer.highestOneBit(Math.min(MAX_REMOVED, removedFrom(records, recordIndex)));
        }
      }
      if (removed) {
        removedLeft--;
      } else if (kind == ELEMENT) {
        pathsOfRow.add(rows, records.path[recordIndex]);
      }
    }
    firstRecord[rows] = records.count;
    pathsOfRow.endPage(rows);
  }

  /** Whether a record that directly follows another one starts a row, runs of plain values aside. */
  private boolean startsRow(final RowRecords records, final int recordIndex, final boolean removed,
      final int removedLeft) {
    final int front = recordIndex - 1;
    if (removed || records.kind[front] == REMOVED) {
      return removedLeft == 0 || !removed || records.kind[front] != REMOVED;
    }
    final int fields = RowRecordKinds.fields(records.kind[recordIndex]);
    if ((fields & STARTS_ROW) != 0
        || records.previousRevision[recordIndex] != records.previousRevision[front]
        || records.lastRevision[recordIndex] != records.lastRevision[front]) {
      return true;
    }
    if ((fields & KEYS) != 0 && (records.children[recordIndex] > 1
        || pathsOfRow.get(rows, records.path[recordIndex]) == ELEMENTS_TOGETHER)) {
      return true;
    }
    final int root = firstRecord[rows - 1];
    final long parent = records.link[PARENT][recordIndex];
    // The records of a row lie side by side, so the key says whether the parent is one of them.
    return parent != records.link[PARENT][root]
        && (parent < records.key(root) || parent >= records.key(recordIndex));
  }

  private static int removedFrom(final RowRecords records, final int recordIndex) {
    int end = recordIndex + 1;
    while (end < records.count && records.kind[end] == REMOVED && records.slot[end] == records.slot[end - 1] + 1) {
      end++;
    }
    return end - recordIndex;
  }

  /**
   * Put the shape of a row where the next one of the batch goes, and list what it does not say.
   *
   * @return its {@link ShapeExtension#size}
   */
  private int describe(final RowRecords records, final int first, final int end) {
    final int behind = shapes.nextLong() + (end - first) * ShapeEntry.LONGS;
    int next = behind;
    if (records.qualified != null) {
      shapes.reserve((end - first) * ShapeEntry.LONGS + longsBehind(records, records.qualified, first, end));
    }
    final long[] entries = shapes.entries;
    int entry = shapes.nextLong();
    int values = 0;
    int hashes = 0;
    for (int recordIndex = first; recordIndex < end; recordIndex++, entry += ShapeEntry.LONGS) {
      final int kind = records.kind[recordIndex];
      final int fields = RowRecordKinds.fields(kind);
      int parent = ShapeEntry.NONE;
      int right = ShapeEntry.NONE;
      int left = ShapeEntry.NONE;
      if ((fields & SIBLINGS) != 0) {
        if (recordIndex == first) {
          parent = ShapeEntry.IN_LANE;
          right = ShapeEntry.IN_LANE;
          left = ShapeEntry.IN_LANE;
        } else {
          parent = link(records, PARENT, recordIndex, first, end);
          right = link(records, RIGHT, recordIndex, first, end);
          left = link(records, LEFT, recordIndex, first, end);
        }
      }
      int firstChild = ShapeEntry.NONE;
      int lastChild = ShapeEntry.NONE;
      int children = 0;
      int descendants = 0;
      if ((fields & CONTAINER) != 0) {
        firstChild = link(records, FIRST, recordIndex, first, end);
        lastChild = link(records, LAST, recordIndex, first, end);
        children = children(records, recordIndex, lastChild);
        descendants = descendants(records, recordIndex, end, lastChild);
      }
      final int valueClass = records.valueClass[recordIndex];
      entries[entry + ShapeEntry.HEAD] = ShapeEntry.head(kind, valueClass, valueClass == ValueClass.NONE
          ? ShapeEntry.NO_VALUE
          : values++, records.path[recordIndex]);
      entries[entry + ShapeEntry.NAME] = ShapeEntry.name(records.name[recordIndex], parent, right);
      entries[entry + ShapeEntry.LINKS] = ShapeEntry.links(left, firstChild, lastChild, hashes);
      entries[entry + ShapeEntry.COUNTS] = ShapeEntry.counts(children, descendants);
      if ((fields & HASH) != 0) {
        hashes++;
      }
      if ((fields & ONLY_XML) != 0) {
        next = describeXml(records, recordIndex, first, end, entry, next);
      }
    }
    return ShapeExtension.size(end - first, next - behind);
  }

  /**
   * Put what only kinds of XML have into an entry of a shape.
   *
   * @param next where the extension of the record goes
   * @return where that of the next record goes
   */
  private int describeXml(final RowRecords records, final int recordIndex, final int first, final int end, final int entry,
      final int next) {
    final long[] entries = shapes.entries;
    final int fields = RowRecordKinds.fields(records.kind[recordIndex]);
    if ((fields & PATH_OF_PARENT) != 0) {
      if (recordIndex > first) {
        final int parent = ShapeEntry.parent(entries[entry + ShapeEntry.NAME]);
        entries[entry + ShapeEntry.HEAD] =
            ShapeEntry.withPath(entries[entry + ShapeEntry.HEAD], pathInFront(records, recordIndex, first, parent));
      }
      return next;
    }
    if ((fields & PARENT_ONLY) != 0) {
      entries[entry + ShapeEntry.NAME] = ShapeEntry.name(records.name[recordIndex], recordIndex == first
          ? ShapeEntry.IN_LANE
          : link(records, PARENT, recordIndex, first, end), ShapeEntry.NONE);
    }
    return describeName(records, records.qualified(), recordIndex, first, end, entry, next);
  }

  /** The path of the parent of a text if it is a record of the row in front, or 0; the marks of a link lead in front of the first record. */
  private static int pathInFront(final RowRecords records, final int recordIndex, final int first, final int parent) {
    final int front = recordIndex + parent;
    return front < first || parent > 0
        ? 0
        : records.path[front];
  }

  /** How many longs the extension of a row takes at most, with those that are 0 in the last unit. */
  private static int longsBehind(final RowRecords records, final QualifiedRecords names, final int first, final int end) {
    int longs = ShapeEntry.LONGS;
    for (int recordIndex = first; recordIndex < end; recordIndex++) {
      if (RowRecordKinds.has(records.kind[recordIndex], QUALIFIED)) {
        longs += ShapeExtension.longs(names.prefix[recordIndex], names.uri[recordIndex], names.keysOf(recordIndex));
      }
    }
    return longs;
  }

  /**
   * Write the extension of a record.
   *
   * @param next where it goes
   * @return where that of the next record goes
   */
  private int describeName(final RowRecords records, final QualifiedRecords names, final int recordIndex, final int first,
      final int end, final int entry, final int next) {
    final long[] entries = shapes.entries;
    final int namespaces = names.namespaces[recordIndex];
    final int attributes = names.attributes[recordIndex];
    final int prefix = names.prefix[recordIndex];
    final int uri = names.uri[recordIndex];
    ShapeExtension.write(entries, entry, next, prefix, uri, namespaces, attributes);
    final int firstKey = names.firstKey[recordIndex];
    for (int index = 0; index < namespaces + attributes; index++) {
      ShapeExtension.writeKey(entries, entry, index,
          link(records, RowPageLayout.LISTED_KEY, names.keys[firstKey + index], recordIndex, first, end));
    }
    final int behind = next + ShapeExtension.longs(prefix, uri, namespaces + attributes);
    // The shape ends with a unit of four longs, in which nothing may be left from another one.
    Arrays.fill(entries, behind, behind + ShapeEntry.LONGS, 0);
    return behind;
  }

  private int link(final RowRecords records, final int which, final int recordIndex, final int first, final int end) {
    return link(records, which, records.link[which][recordIndex], recordIndex, first, end);
  }

  private int link(final RowRecords records, final int which, final long target, final int recordIndex, final int first,
      final int end) {
    if (target == NO_LINK) {
      return ShapeEntry.NONE;
    }
    final long root = records.key(first);
    final long own = records.key(recordIndex);
    final long distance = target - own;
    if (distance != 0 && (target >= root && target <= root + (end - first)
        || distance >= -ShapeEntry.NEAR && distance <= ShapeEntry.NEAR)) {
      return (int) distance;
    }
    if (which == PARENT) {
      // Its parent is not in the row, so it is that of the root: any other one starts a row.
      return ShapeEntry.AS_ROOT;
    }
    list(records, recordIndex, which, distance);
    return ShapeEntry.LISTED;
  }

  private int children(final RowRecords records, final int recordIndex, final int lastChild) {
    final long children = records.children[recordIndex];
    if (lastChild != ShapeEntry.LISTED && children <= ShapeEntry.MAX_COUNT) {
      return (int) children;
    }
    list(records, recordIndex, RowPageLayout.LISTED_CHILDREN, children);
    return ShapeEntry.COUNT_LISTED;
  }

  private int descendants(final RowRecords records, final int recordIndex, final int end, final int lastChild) {
    final long descendants = records.descendants[recordIndex];
    if (descendants == RowRecords.COUNT_ABSENT) {
      return ShapeEntry.COUNT_ABSENT;
    }
    if (lastChild != ShapeEntry.LISTED && descendants <= Math.max(ShapeEntry.NEAR, end - 1 - recordIndex)) {
      return (int) descendants;
    }
    list(records, recordIndex, RowPageLayout.LISTED_DESCENDANTS, descendants);
    return ShapeEntry.COUNT_LISTED;
  }

  private void list(final RowRecords records, final int recordIndex, final int what, final long value) {
    listedKeys[listed] = (long) records.slot[recordIndex] << RowPageLayout.LISTED_SLOT_SHIFT | what;
    listedValues[listed++] = value;
  }
}
