/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/**
 * The shape table of one revision in memory (FMT-266, FMT-267): the shapes with the numbers 0 to
 * {@link #size()} - 1. It never changes and can be read by any number of threads.
 *
 * <p>
 * A table that a transaction of this process has written has all shapes, and tables of several revisions share their memory.
 * One that was read from the store loads a shape when it is asked for the first time; after that no read of the shape takes a lock or
 * allocates. A shape can stand at another place in the {@linkplain #entries() entries} of another table.
 */
public final class ShapeTable {

  /** The most shapes of a resource. */
  public static final int MAX_SHAPES = 1 << 16;
  /** The most records of all shapes of a resource. */
  public static final int MAX_RECORDS = 1 << 20;

  /** The table of a resource without a shape. */
  public static final ShapeTable EMPTY = new ShapeTable(ShapeStore.empty(), 0, ShapeSegments.NONE);

  /**
   * Reads the pages of a shape table. A table keeps it and may ask it for an older segment at any time, on the thread that needs a
   * shape.
   */
  @FunctionalInterface
  public interface PageSource {
    ShapeTablePage read(PageReference reference);

    /** What a reader of the table gets when a page cannot be read or is damaged. */
    default RuntimeException unreadable(final RuntimeException cause) {
      return cause;
    }
  }

  /** Has all shapes, or is {@code null} if {@link #loader} has those that were asked for. */
  private final @Nullable ShapeStore all;
  private final @Nullable ShapeLoader loader;
  private final int size;
  private final ShapeSegments segments;

  ShapeTable(final ShapeStore store, final int size, final ShapeSegments segments) {
    this.all = store;
    this.loader = null;
    this.size = size;
    this.segments = segments;
  }

  private ShapeTable(final ShapeLoader loader) {
    this.all = null;
    this.loader = loader;
    this.size = loader.size();
    this.segments = loader.segments();
  }

  /**
   * Take the newest page of a table. No shape is loaded.
   *
   * @param known a table of the same resource; the segments that both have are not read twice. It need
   *        not belong to the same history: what differs is read
   * @param newest the newest page
   * @param head the reference of the newest page, from a revision root
   * @param source reads the other pages
   */
  public static ShapeTable of(final ShapeTable known, final ShapeTablePage newest, final PageReference head,
      final PageSource source) {
    final int size = newest.firstShape() + newest.shapes();
    final ShapeStore all = known.all;
    return all != null && known.segments.sharedShapes(newest, head) == size
        ? new ShapeTable(all, size, ShapeSegments.of(newest, head))
        : new ShapeTable(new ShapeLoader(known, newest, head, source));
  }

  /** The number of shapes. */
  public int size() {
    return size;
  }

  /**
   * The {@link ShapeEntry} records of all shapes. The array is shared
   * and must not be changed; shapes behind {@link #size()} are not part of this table.
   */
  public long[] entries() {
    ShapeStore store = store();
    for (int shape = 0; shape < size; shape++) {
      store = with(shape);
    }
    return store.entries;
  }

  /** The first long of a shape in {@link #entries()}. */
  public int firstLong(final int shape) {
    return ShapeStore.firstLongOf(directoryEntry(shape));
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
    return with(shape).directory[shape];
  }

  /** A store that has a shape. */
  ShapeStore with(final int shape) {
    if (shape < 0 || shape >= size) {
      throw new IndexOutOfBoundsException("Shape " + shape + " of " + size);
    }
    final ShapeStore store = store();
    return loader == null || store.has(shape)
        ? store
        : loader.load(shape);
  }

  /**
   * A store that has several shapes, for the inner loop of a reader. What it has does not move in it.
   *
   * @param numbers numbers below {@link #size()}
   */
  ShapeStore with(final int[] numbers, final int count) {
    final ShapeStore store = store();
    if (loader != null) {
      for (int i = 0; i < count; i++) {
        if (!store.has(numbers[i])) {
          return loader.load(numbers, count);
        }
      }
    }
    return store;
  }

  /** Has the shapes that were asked for until now, or all. */
  ShapeStore store() {
    final ShapeStore store = all;
    if (store != null) {
      return store;
    }
    return requireNonNull(loader).store();
  }

  ShapeSegments segments() {
    return segments;
  }

  /** A table that has at least the first {@code shapes} of this one and does not need another one for them, if possible. */
  ShapeTable ownerOf(final int shapes) {
    ShapeTable table = this;
    for (ShapeTable next = table; next != null; next = next.loader == null
        ? null
        : next.loader.ownerOf(shapes)) {
      table = next;
    }
    return table;
  }

  /** Whether this is the table whose newest page {@code head} names. */
  public boolean isStoredAt(final PageReference head) {
    return size != 0 && segments.endWith(head);
  }

  /** Whether the table has all of its shapes in memory in the order of their numbers, as whoever adds some needs it. */
  public boolean isComplete() {
    return loader == null;
  }

  /** This table with all of its shapes in memory. */
  public ShapeTable complete() {
    return loader == null
        ? this
        : loader.complete();
  }
}
