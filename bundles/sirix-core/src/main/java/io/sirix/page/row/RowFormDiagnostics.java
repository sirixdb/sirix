/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.util.concurrent.atomic.LongAdder;

/**
 * What the reader of row pages does for a step (FMT-272, <em>Work</em>), and how long the writer looks for the form of a
 * link lane. Off in production: the gate is a constant, so a compiled method has nothing of it. The totals are those of
 * the process.
 */
public final class RowFormDiagnostics {

  /** Whether the counters count: {@code -Dsirix.rowform.workDiag=true}. */
  public static final boolean ENABLED = Boolean.getBoolean("sirix.rowform.workDiag");

  private static final LongAdder PAGE_LOOKUPS = new LongAdder();
  private static final LongAdder LONG_WAYS_TO_PAGES = new LongAdder();
  private static final LongAdder ROW_LOOKUPS = new LongAdder();
  private static final LongAdder LONG_WAYS = new LongAdder();
  private static final LongAdder SHAPE_LONGS = new LongAdder();
  private static final LongAdder PAGE_LONGS = new LongAdder();
  private static final LongAdder LANE_WIDTHS = new LongAdder();
  private static final LongAdder LINKS_CHECKED = new LongAdder();
  private static final LongAdder PLACES_OF_VALUES = new LongAdder();
  private static final LongAdder TEXTS_WRITTEN_OUT = new LongAdder();

  /** What a test does in the middle of a read. */
  // Sonar S3077: volatile publishes the test callback reference. It does not protect mutable callback state.
  @SuppressWarnings("java:S3077")
  private static volatile @Nullable Runnable atPageRead;

  private RowFormDiagnostics() {
    throw new AssertionError("no instances");
  }

  /** Somebody asks the page cache or the page tree for the document page of a record, in whatever form it is. */
  public static void pageLookup() {
    if (ENABLED) {
      PAGE_LOOKUPS.increment();
    }
  }

  /** The document page of a record is not found in memory at once, but on the way that all indexes and all states of a page share. */
  public static void longWayToPage() {
    if (ENABLED) {
      LONG_WAYS_TO_PAGES.increment();
    }
  }

  /** Somebody looks for a record of a page of rows on the way that all forms and all indexes share. */
  public static void longWay() {
    if (ENABLED) {
      LONG_WAYS.increment();
    }
  }

  /**
   * A row was looked up, which reads a long of its shape.
   *
   * @param longs how many it reads from the page
   */
  static void rowLookup(final int longs) {
    if (ENABLED) {
      ROW_LOOKUPS.increment();
      SHAPE_LONGS.increment();
      pageRead(longs);
    }
  }

  static void shapeLong() {
    if (ENABLED) {
      SHAPE_LONGS.increment();
    }
  }

  static void pageLongs(final int count) {
    if (ENABLED) {
      pageRead(count);
    }
  }

  private static void pageRead(final int count) {
    PAGE_LONGS.add(count);
    final Runnable action = atPageRead;
    if (action != null) {
      action.run();
    }
  }

  /**
   * Run this wherever {@link #pageLongs()} counts, just before the page memory is read, or {@code null} for nothing. A test
   * gives a page back there, which another thread does at any time. Without the counters nothing runs.
   */
  public static void atPageRead(final @Nullable Runnable action) {
    atPageRead = action;
  }

  static void laneWidth() {
    if (ENABLED) {
      LANE_WIDTHS.increment();
    }
  }

  static void linkChecked() {
    if (ENABLED) {
      LINKS_CHECKED.increment();
    }
  }

  static void placeOfValue() {
    if (ENABLED) {
      PLACES_OF_VALUES.increment();
    }
  }

  static void textsWrittenOut(final int count) {
    if (ENABLED) {
      TEXTS_WRITTEN_OUT.add(count);
    }
  }

  /** Texts of packed columns that were written out behind the bodies of opened pages. */
  public static long textsWrittenOut() {
    return TEXTS_WRITTEN_OUT.sum();
  }

  /** Places of values that were written into the tables of opened pages. */
  public static long placesOfValues() {
    return PLACES_OF_VALUES.sum();
  }

  /** Links whose target was compared with node 0 when a page was opened. */
  public static long linksChecked() {
    return LINKS_CHECKED.sum();
  }

  /** Document pages that were asked for by a cursor or for a record. */
  public static long pageLookups() {
    return PAGE_LOOKUPS.sum();
  }

  /** Document pages of a record that were looked for on the way that all indexes share. */
  public static long longWaysToPages() {
    return LONG_WAYS_TO_PAGES.sum();
  }

  /** Searches for the row of a slot in the table of an opened page. */
  public static long rowLookups() {
    return ROW_LOOKUPS.sum();
  }

  /** Records of pages of rows that were not found on the short way: those that no row has, or that lie elsewhere. */
  public static long longWays() {
    return LONG_WAYS.sum();
  }

  /** Longs that were read from shapes in memory, of which a record has {@value ShapeEntry#LONGS}. */
  public static long shapeLongs() {
    return SHAPE_LONGS.sum();
  }

  /** Loads of up to eight bytes from the memory of an opened page, table and stored bytes alike, but for texts. */
  public static long pageLongs() {
    return PAGE_LONGS.sum();
  }

  /** Widths of link lanes that were compared with the best form so far. */
  public static long laneWidths() {
    return LANE_WIDTHS.sum();
  }
}
