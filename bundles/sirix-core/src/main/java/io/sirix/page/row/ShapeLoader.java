/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import org.jspecify.annotations.Nullable;

import java.util.Arrays;

/**
 * Loads the shapes of a stored table when somebody asks for them (FMT-267): it reads a segment when a shape of it is asked for,
 * and takes only this shape from it. What is loaded is read without a lock; loading holds the monitor.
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
  private static final int[] NONE_READ_OVER = {};

  /**
   * A segment of which not all shapes are loaded. It is gone through from its start up to the largest number that was asked for, because
   * a shape does not say how long it is; whoever asks for one that was read over finds its place here.
   */
  private static final class Part {
    private final ShapeReader reader;
    private final int first;
    private final int shapes;
    /** The first shape that was not read yet, and where it starts. */
    private int next;
    private int startOfNext;
    /** How many shapes of the segment are not loaded. */
    private int missing;
    /** Where each shape starts that was read over, with room for those in front of the largest number that was asked for. */
    private int[] starts = NONE_READ_OVER;

    Part(final ShapeTablePage page) {
      reader = new ShapeReader(page.storedShapes());
      first = page.firstShape();
      next = first;
      shapes = page.shapes();
      missing = shapes;
    }

    /** Make room for the places of the shapes in front of one. */
    void makeRoomInFrontOf(final int shape) {
      final int needed = shape - first;
      if (shape > next && needed > starts.length) {
        starts = Arrays.copyOf(starts, Math.min(shapes, Math.max(needed, 2 * starts.length)));
      }
    }

    void readOver(final int shape, final int start) {
      starts[shape - first] = start;
    }

    int startOf(final int shape) {
      return starts[shape - first];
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
  /** How many bytes the shapes took that this loader has read, and how many records they have. */
  private long bytesRead;
  private long recordsRead;
  private long shapesRead;
  /** How many of the shapes that are asked for now are not loaded. */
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
        if (!store.has(numbers[i])) {
          asked++;
        }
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
      asked = 1;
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
      asked--;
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
    // If a shape is damaged the segment is read again the next time, and what is loaded is kept.
    parts[segment] = null;
    if (number < part.next) {
      part.reader.moveTo(part.startOf(number));
      takeNext(part, number, part.reader.next());
    } else {
      readUpTo(part, number);
    }
    if (part.missing > 0) {
      parts[segment] = part;
    }
  }

  /** Read the shapes in front of one over, and take that one. */
  private void readUpTo(final Part part, final int number) {
    final ShapeReader reader = part.reader;
    part.makeRoomInFrontOf(number);
    reader.moveTo(part.startOfNext);
    while (part.next <= number) {
      final int shape = part.next;
      final int start = part.startOfNext;
      // One that was loaded before the segment had to be read again is read over too.
      final int records = shape == number
          ? reader.next()
          : reader.readOver();
      if (shape == part.first + part.shapes - 1) {
        // Before the shape is taken: a page that names it is refused each time.
        reader.requireEnd(part.shapes);
      }
      bytesRead += reader.position() - start;
      recordsRead += records;
      shapesRead++;
      if (shape == number) {
        takeNext(part, number, records);
      } else if (store.has(shape)) {
        part.missing--;
      } else {
        part.readOver(shape, start);
      }
      part.startOfNext = reader.position();
      part.next++;
    }
  }

  private void takeNext(final Part part, final int number, final int records) {
    asked--;
    take(number, part.reader.entries(), 0, records, withSpare(recordsRead * Math.max(0, asked) / shapesRead),
        expectedRecords());
    part.missing--;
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
