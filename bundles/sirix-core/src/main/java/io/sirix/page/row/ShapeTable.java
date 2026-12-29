/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import org.jspecify.annotations.Nullable;

/**
 * The shape table of one revision in memory (FMT-266, FMT-267): the shapes with the numbers 0 to
 * {@link #size()} - 1. It is immutable and can be read by any number of threads without a lock; no
 * read allocates. Tables of several revisions share their memory.
 */
public final class ShapeTable {

  /** The most shapes of a resource. */
  public static final int MAX_SHAPES = 1 << 16;
  /** The most records of all shapes of a resource. */
  public static final int MAX_RECORDS = 1 << 20;

  /** The table of a resource without a shape. */
  public static final ShapeTable EMPTY = new ShapeTable(ShapeStore.empty(), 0, ShapeSegments.NONE);

  /** Reads one page of a shape table. */
  @FunctionalInterface
  public interface PageSource {
    ShapeTablePage read(PageReference reference);
  }

  private final ShapeStore store;
  private final long[] entries;
  private final long[] directory;
  private final int size;
  private final ShapeSegments segments;

  ShapeTable(final ShapeStore store, final int size, final ShapeSegments segments) {
    this.store = store;
    this.entries = store.entries;
    this.directory = store.directory;
    this.size = size;
    this.segments = segments;
  }

  /** The number of shapes. */
  public int size() {
    return size;
  }

  /**
   * The {@link ShapeEntry} records of all shapes, for the inner loop of a reader. The array is shared
   * and must not be changed; shapes behind {@link #size()} are not part of this table.
   */
  public long[] entries() {
    return entries;
  }

  /** The first long of a shape in {@link #entries()}. */
  public int firstLong(final int shape) {
    return ShapeStore.firstLongOf(directoryEntry(shape));
  }

  /** How many longs of {@link #entries()} belong to this table. */
  int longs() {
    return size == 0
        ? 0
        : firstLong(size - 1) + records(size - 1) * ShapeEntry.LONGS;
  }

  /** The records of a shape. */
  public int records(final int shape) {
    return ShapeStore.recordsOf(directoryEntry(shape));
  }

  /** The records of a shape that have a value. */
  public int values(final int shape) {
    return ShapeStore.valuesOf(directoryEntry(shape));
  }

  private long directoryEntry(final int shape) {
    if (shape < 0 || shape >= size) {
      throw new IndexOutOfBoundsException("Shape " + shape + " of " + size);
    }
    return directory[shape];
  }

  ShapeStore store() {
    return store;
  }

  ShapeSegments segments() {
    return segments;
  }

  /** Whether this is the table whose newest page {@code head} names. */
  public boolean isStoredAt(final PageReference head) {
    return size != 0 && segments.endWith(head);
  }

  /**
   * Read a table.
   *
   * @param known a table of the same resource; the shapes that both have are not stored twice. It need
   *        not belong to the same history: what differs is read
   * @param head the reference of the newest page, from a revision root
   * @param source reads the pages
   * @throws IllegalStateException if a page is damaged or does not fit the others
   */
  public static ShapeTable read(final ShapeTable known, final PageReference head, final PageSource source) {
    final ShapeTablePage newest = source.read(head);
    final ShapeSegments old = known.segments;
    final int older = newest.olderSegments();
    int segment = 0;
    int number = 0;
    while (segment < older && segment < old.count() && old.isOlderSegmentOf(newest, segment)) {
      number += newest.olderShapes(segment++);
    }
    final Builder builder = new Builder(known, number);
    for (; segment < older; segment++) {
      final ShapeTablePage page = source.read(newest.olderReference(segment));
      if (page.shapes() != newest.olderShapes(segment) || page.shapeBytes().length != newest.olderBytes(segment)
          || page.firstShape() != builder.number) {
        throw new IllegalStateException("Damaged shape table: the page at " + newest.olderReference(segment).getKey()
            + " is not segment " + segment + " of the page at " + head.getKey());
      }
      builder.add(page);
    }
    builder.add(newest);
    return builder.build(ShapeSegments.of(newest, head));
  }

  /** Compares shapes with the known table as long as they are the same, then takes them itself. */
  private static final class Builder {
    private final ShapeTable known;
    private int number;
    private @Nullable ShapeAppender appender;

    Builder(final ShapeTable known, final int number) {
      this.known = known;
      this.number = number;
    }

    void add(final ShapeTablePage page) {
      final ShapeReader reader = new ShapeReader(page.shapeBytes());
      for (int shape = 0; shape < page.shapes(); shape++) {
        final int records = reader.next();
        if (appender == null && number < known.size
            && known.store.isEqual(number, reader.entries(), 0, records)) {
          number++;
          continue;
        }
        if (appender == null) {
          appender = new ShapeAppender(known, number);
        }
        if (!appender.append(reader.entries(), records)) {
          throw new IllegalStateException("Damaged shape table: shape " + number
              + " is an earlier one once more, or one more than the table can have");
        }
        number++;
      }
      reader.requireEnd(page.shapes());
    }

    ShapeTable build(final ShapeSegments segments) {
      return new ShapeTable(appender == null
          ? known.store
          : appender.store(), number, segments);
    }
  }
}
