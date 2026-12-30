/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import org.jspecify.annotations.Nullable;

/**
 * Loads the shapes of a stored table when somebody asks for them (FMT-267): it reads a segment when a shape of it is asked for,
 * and takes from it the shapes up to that one. What is loaded is read without a lock; loading holds the monitor.
 *
 * <p>
 * Shapes that another table has in the same segments are taken from there. That table may be asked to load them.
 */
final class ShapeLoader {

  /**
   * From 1 / 32 of the bytes on the records of all shapes are estimated from those that are loaded, with 1 / 8 more, because a
   * store that is a little too small has to be copied into one that is much too large.
   */
  private static final int ESTIMATE_SHIFT = 5;
  private static final int SPARE_SHIFT = 3;

  /** A segment of which not all shapes are loaded. */
  private static final class Part {
    private final ShapeReader reader;
    private int next;

    Part(final ShapeTablePage page) {
      reader = new ShapeReader(page.storedShapes());
      next = page.firstShape();
    }
  }

  private final ShapeTable.PageSource source;
  private final ShapeSegments segments;
  /** For each segment its first shape, and behind the last one how many shapes there are. */
  private final int[] firstShape;
  private final @Nullable Part[] parts;
  private final long bytes;

  /** Has the first {@link #shared} shapes of this table. */
  private final @Nullable ShapeTable other;
  private final int shared;

  // Sonar S3077: shapes are added under the lock, and each is published by the release of its entry in the
  // directory (ShapeStore.has).
  @SuppressWarnings("java:S3077")
  private volatile ShapeStore store;
  /** How many bytes the shapes took that this loader has read. */
  private long bytesRead;
  private int recordsRead;
  private int shapesRead;
  /** The largest number of those that are asked for now. */
  private int asked;
  /** Whether somebody loads the whole table. */
  private boolean isAllWanted;

  /**
   * @param known a table that may share segments with this one
   * @param newest the newest page of the table
   * @param head where it is stored
   * @param source reads the other pages
   */
  ShapeLoader(final ShapeTable known, final ShapeTablePage newest, final PageReference head,
      final ShapeTable.PageSource source) {
    this.source = source;
    this.segments = ShapeSegments.of(newest, head);
    this.firstShape = new int[segments.count() + 1];
    long allBytes = 0;
    for (int segment = 0; segment < segments.count(); segment++) {
      firstShape[segment + 1] = firstShape[segment] + segments.shapes()[segment];
      allBytes += segments.bytes()[segment];
    }
    this.bytes = allBytes;
    this.shared = known.segments().sharedShapes(newest, head);
    this.other = shared == 0
        ? null
        : known.ownerOf(shared);
    this.store = ShapeStore.toLoad(size());
    this.parts = new Part[segments.count()];
    if (shared < size()) {
      parts[parts.length - 1] = new Part(newest);
    }
  }

  int size() {
    return firstShape[firstShape.length - 1];
  }

  ShapeSegments segments() {
    return segments;
  }

  /** Has the shapes that were asked for until now. */
  ShapeStore store() {
    return store;
  }

  /** The table that has the first shapes of this one, if it has at least so many of them. */
  @Nullable ShapeTable ownerOf(final int shapes) {
    return shapes <= shared
        ? other
        : null;
  }

  /**
   * Load shapes.
   *
   * @param numbers numbers below {@link #size()}
   * @return a store that has them, in which those that were loaded before stand where they stood
   */
  synchronized ShapeStore load(final int[] numbers, final int count) {
    try {
      asked = 0;
      for (int i = 0; i < count; i++) {
        asked = Math.max(asked, numbers[i]);
      }
      for (int i = 0; i < count; i++) {
        loadOne(numbers[i]);
      }
    } catch (final RuntimeException damaged) {
      throw source.unreadable(damaged);
    }
    return store;
  }

  /** Load one shape. */
  synchronized ShapeStore load(final int number) {
    try {
      asked = number;
      loadOne(number);
    } catch (final RuntimeException damaged) {
      throw source.unreadable(damaged);
    }
    return store;
  }

  private void loadOne(final int number) {
    if (store.has(number)) {
      return;
    }
    final ShapeTable owner = other;
    if (number < shared && owner != null) {
      final ShapeStore theirs = owner.with(number);
      final long found = theirs.directory[number];
      take(number, theirs.entries, ShapeStore.firstLongOf(found), ShapeStore.recordsOf(found), 0, 0);
      return;
    }
    int segment = parts.length - 1;
    while (firstShape[segment] > number) {
      segment--;
    }
    Part part = parts[segment];
    if (part == null) {
      part = open(segment);
    }
    // If a shape is damaged the segment is read again the next time, and the shapes in front of it are kept.
    parts[segment] = null;
    final ShapeReader reader = part.reader;
    final int last = firstShape[segment + 1] - 1;
    while (part.next <= number) {
      final int from = reader.position();
      final int records = reader.next();
      if (part.next == last) {
        // Before the shape is taken: a page that names it is refused each time.
        reader.requireEnd(segments.shapes()[segment]);
      }
      if (!store.has(part.next)) {
        final int size = reader.position() - from;
        bytesRead += size;
        recordsRead += records;
        shapesRead++;
        final int ahead = Math.max(0, Math.min(asked, last) - part.next);
        take(part.next, reader.entries(), 0, records, withSpare((long) recordsRead * ahead / shapesRead),
            expectedRecords());
      }
      part.next++;
    }
    if (part.next <= last) {
      parts[segment] = part;
    }
  }

  private int expectedRecords() {
    if (bytesRead < bytes >>> ESTIMATE_SHIFT) {
      return 0;
    }
    return withSpare(recordsRead * bytes / bytesRead);
  }

  private static int withSpare(final long records) {
    return (int) Math.min(ShapeTable.MAX_RECORDS, records + (records >>> SPARE_SHIFT));
  }

  /**
   * @param ahead how many records the shapes seem to have that will be loaded behind this one
   * @param expected how many records all shapes seem to have, 0 if that is not known
   */
  private void take(final int number, final long[] entries, final int first, final int records, final int ahead,
      final int expected) {
    final ShapeStore current = store;
    if (current.records + records > ShapeTable.MAX_RECORDS) {
      throw new IllegalStateException(
          "Damaged shape table: shape " + number + " is one more than the table can have");
    }
    final ShapeStore target = current.withRoomForLoaded(records, records + ahead, expected, isAllWanted);
    target.put(number, entries, first, records);
    store = target;
  }

  private Part open(final int segment) {
    final PageReference reference = new PageReference().setKey(segments.keys()[segment]);
    reference.setHash(segments.hashes()[segment]);
    final ShapeTablePage page = source.read(reference);
    if (page.shapes() != segments.shapes()[segment]
        || page.storedShapes().byteSize() != segments.bytes()[segment] || page.firstShape() != firstShape[segment]) {
      throw new IllegalStateException("Damaged shape table: the page at " + reference.getKey() + " is not segment "
          + segment + " of the page at " + segments.keys()[segments.count() - 1]);
    }
    return new Part(page);
  }

  /** The table with all shapes, in the order of their numbers, for a writer that adds some. */
  synchronized ShapeTable complete() {
    isAllWanted = true;
    try {
      final int size = size();
      for (int number = 0; number < size; number++) {
        loadOne(number);
      }
      final ShapeStore from = store;
      final ShapeStore all = ShapeStore.withRoom(size, from.records);
      for (int number = 0; number < size; number++) {
        final long found = from.directory[number];
        final int first = ShapeStore.firstLongOf(found);
        final int records = ShapeStore.recordsOf(found);
        final long hash = ShapeCodec.hash(from.entries, first, records);
        if (all.find(from.entries, first, records, hash, number) >= 0) {
          throw new IllegalStateException(
              "Damaged shape table: shape " + number + " is an earlier one once more");
        }
        all.append(from.entries, first, records, hash);
      }
      return new ShapeTable(all, size, segments);
    } catch (final RuntimeException damaged) {
      throw source.unreadable(damaged);
    }
  }
}
