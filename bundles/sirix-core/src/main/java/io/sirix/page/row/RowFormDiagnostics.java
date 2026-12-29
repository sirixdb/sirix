/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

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
  private static final LongAdder ROW_LOOKUPS = new LongAdder();
  private static final LongAdder LONG_WAYS = new LongAdder();
  private static final LongAdder SHAPE_LONGS = new LongAdder();
  private static final LongAdder PAGE_LONGS = new LongAdder();
  private static final LongAdder LANE_WIDTHS = new LongAdder();
  private static final LongAdder LINKS_CHECKED = new LongAdder();
  private static final LongAdder PLACES_OF_VALUES = new LongAdder();

  private RowFormDiagnostics() {
    throw new AssertionError("no instances");
  }

  /** Somebody asks the page cache or the page tree for the document page of a record, in whatever form it is. */
  public static void pageLookup() {
    if (ENABLED) {
      PAGE_LOOKUPS.increment();
    }
  }

  /** Somebody looks for a record of a page of rows on the way that all forms and all indexes share. */
  public static void longWay() {
    if (ENABLED) {
      LONG_WAYS.increment();
    }
  }

  static void rowLookup() {
    if (ENABLED) {
      ROW_LOOKUPS.increment();
    }
  }

  static void shapeLong() {
    if (ENABLED) {
      SHAPE_LONGS.increment();
    }
  }

  static void pageLongs(final int count) {
    if (ENABLED) {
      PAGE_LONGS.add(count);
    }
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
