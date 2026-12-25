/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.pageskip;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.RoaringBitmap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class PageSkipRegistryTest {

  private static final long INCARNATION = 0x1234_5678_9ABC_DEF0L;

  @AfterEach
  void tearDown() {
    PageSkipRegistry.clear();
  }

  @Test
  void lookupMissesBeforeAnyScan() {
    assertNull(PageSkipRegistry.lookup("res/A"));
  }

  @Test
  void recordedBitmapReturnedInOrder() {
    final RoaringBitmap bm = new RoaringBitmap();
    bm.add(3);
    bm.add(7);
    bm.add(42);
    PageSkipRegistry.recordCompleteScan("res/A", 100 /* nameKey */, bm, INCARNATION, 3);

    final PageSkipRegistry.Handle h = PageSkipRegistry.lookup("res/A");
    final int[] pages = h.pagesFor(100, INCARNATION, 3);
    assertArrayEquals(new int[] {3, 7, 42}, pages);
  }

  @Test
  void emptyBitmapStillCached() {
    PageSkipRegistry.recordCompleteScan("res/A", 42, new RoaringBitmap(), INCARNATION, 3);
    final PageSkipRegistry.Handle h = PageSkipRegistry.lookup("res/A");
    final int[] pages = h.pagesFor(42, INCARNATION, 3);
    assertEquals(0, pages.length, "empty cached bitmap must still be returned — tells caller no page has this nameKey");
  }

  /**
   * Any commit may put the field on another page; a truncation lets another revision take the number.
   */
  @Test
  void aBitmapServesOnlyTheRevisionItWasBuiltFrom() {
    PageSkipRegistry.recordCompleteScan("res/A", 100, RoaringBitmap.bitmapOf(1, 2, 3), INCARNATION, 3);
    final PageSkipRegistry.Handle h = PageSkipRegistry.lookup("res/A");
    assertArrayEquals(new int[] {1, 2, 3}, h.pagesFor(100, INCARNATION, 3));
    assertNull(h.pagesFor(100, INCARNATION, 4));
    assertNull(h.pagesFor(100, INCARNATION, 2));
    assertNull(h.pagesFor(100, INCARNATION + 1, 3));
    assertNull(h.pagesFor(999, INCARNATION, 3));
  }

  @Test
  void aScanOfAnotherRevisionReplacesTheBitmap() {
    PageSkipRegistry.recordCompleteScan("res/A", 7, RoaringBitmap.bitmapOf(1), INCARNATION, 3);
    PageSkipRegistry.recordCompleteScan("res/A", 7, RoaringBitmap.bitmapOf(1, 5), INCARNATION, 4);
    final PageSkipRegistry.Handle h = PageSkipRegistry.lookup("res/A");
    assertArrayEquals(new int[] {1, 5}, h.pagesFor(7, INCARNATION, 4));
    assertNull(h.pagesFor(7, INCARNATION, 3));
    PageSkipRegistry.recordCompleteScan("res/A", 7, RoaringBitmap.bitmapOf(9), INCARNATION + 1, 4);
    assertArrayEquals(new int[] {9}, h.pagesFor(7, INCARNATION + 1, 4));
    assertEquals(1, h.size());
  }

  /** The diagnostic view names no revision, so it is the last scan's, and tells "none" by null. */
  @Test
  void theDiagnosticViewShowsTheLastScan() {
    PageSkipRegistry.recordCompleteScan("res/A", 7, RoaringBitmap.bitmapOf(1), INCARNATION, 3);
    PageSkipRegistry.recordCompleteScan("res/A", 7, RoaringBitmap.bitmapOf(2, 5), INCARNATION, 4);
    PageSkipRegistry.recordCompleteScan("res/A", 8, new RoaringBitmap(), INCARNATION, 4);
    final PageSkipRegistry.Handle h = PageSkipRegistry.lookup("res/A");
    assertArrayEquals(new int[] {2, 5}, h.pagesForOrNull(7));
    assertNull(h.pagesForOrNull(8), "no page has the field");
    assertNull(h.pagesForOrNull(9), "the field was never scanned");
  }

  @Test
  void firstWriterWinsIsolation() {
    final RoaringBitmap first = new RoaringBitmap();
    first.add(10);
    first.add(20);
    PageSkipRegistry.recordCompleteScan("res/A", 7, first, INCARNATION, 3);

    // A later scan may observe different pages (e.g. race where the
    // cache was temporarily gone); we keep the first published entry.
    final RoaringBitmap later = new RoaringBitmap();
    later.add(99);
    PageSkipRegistry.recordCompleteScan("res/A", 7, later, INCARNATION, 3);

    final PageSkipRegistry.Handle h = PageSkipRegistry.lookup("res/A");
    assertArrayEquals(new int[] {10, 20}, h.pagesFor(7, INCARNATION, 3));
  }

  @Test
  void perResourceIsolation() {
    final RoaringBitmap a = new RoaringBitmap();
    a.add(1);
    a.add(2);
    final RoaringBitmap b = new RoaringBitmap();
    b.add(5);
    b.add(6);
    PageSkipRegistry.recordCompleteScan("res/A", 7, a, INCARNATION, 3);
    PageSkipRegistry.recordCompleteScan("res/B", 7, b, INCARNATION, 3);
    assertArrayEquals(new int[] {1, 2}, PageSkipRegistry.lookup("res/A").pagesFor(7, INCARNATION, 3));
    assertArrayEquals(new int[] {5, 6}, PageSkipRegistry.lookup("res/B").pagesFor(7, INCARNATION, 3));
  }

  @Test
  void uninstallRemovesResource() {
    PageSkipRegistry.recordCompleteScan("res/X", 1, new RoaringBitmap(), INCARNATION, 3);
    assertTrue(PageSkipRegistry.lookup("res/X") != null);
    PageSkipRegistry.uninstall("res/X");
    assertNull(PageSkipRegistry.lookup("res/X"));
  }
}
