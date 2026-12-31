/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.pageskip;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.RoaringBitmap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class PageSkipRegistryTest {

  @AfterEach
  void tearDown() {
    PageSkipRegistry.clear();
  }

  @Test
  void lookupMissesBeforeAnyScan() {
    assertNull(PageSkipRegistry.lookup("res/A"));
  }

  @Test
  void theRecordedPagesComeBackInOrder() {
    PageSkipRegistry.handleFor("res/A").record(100, 3, 77L, RoaringBitmap.bitmapOf(42, 3, 7));

    assertArrayEquals(new int[] {3, 7, 42}, PageSkipRegistry.lookup("res/A").pagesOf(100, 3, 77L));
  }

  @Test
  void aScanThatFoundNoPageIsRememberedToo() {
    PageSkipRegistry.handleFor("res/A").record(42, 1, 5L, new RoaringBitmap());

    assertArrayEquals(new int[0], PageSkipRegistry.lookup("res/A").pagesOf(42, 1, 5L),
        "no page to visit is an answer, and not the same as an unknown one");
  }

  @Test
  @Verifies("QRY-209")
  void pagesAreGivenForTheRevisionTheyWereReadFromOnly() {
    final PageSkipRegistry.Handle pages = PageSkipRegistry.handleFor("res/A");
    pages.record(100, 3, 77L, RoaringBitmap.bitmapOf(1, 2, 3));

    assertNull(pages.pagesOf(100, 4, 78L), "the next revision");
    assertNull(pages.pagesOf(100, 2, 76L), "the revision before");
    assertNull(pages.pagesOf(100, 3, 99L), "another revision 3, after a truncation or in a new resource");
    assertNull(pages.pagesOf(999, 3, 77L), "another field");

    pages.record(100, 4, 78L, RoaringBitmap.bitmapOf(1, 9));
    assertArrayEquals(new int[] {1, 9}, pages.pagesOf(100, 4, 78L));
    assertArrayEquals(new int[] {1, 2, 3}, pages.pagesOf(100, 3, 77L), "both revisions keep their own");
  }

  @Test
  void theFirstScanOfARevisionIsKept() {
    final PageSkipRegistry.Handle pages = PageSkipRegistry.handleFor("res/A");
    pages.record(7, 1, 5L, RoaringBitmap.bitmapOf(10, 20));
    pages.record(7, 1, 5L, RoaringBitmap.bitmapOf(99));

    assertArrayEquals(new int[] {10, 20}, pages.pagesOf(7, 1, 5L));
  }

  @Test
  void resourcesDoNotSeeEachOther() {
    PageSkipRegistry.handleFor("res/A").record(7, 1, 5L, RoaringBitmap.bitmapOf(1, 2));
    PageSkipRegistry.handleFor("res/B").record(7, 1, 5L, RoaringBitmap.bitmapOf(5, 6));

    assertArrayEquals(new int[] {1, 2}, PageSkipRegistry.lookup("res/A").pagesOf(7, 1, 5L));
    assertArrayEquals(new int[] {5, 6}, PageSkipRegistry.lookup("res/B").pagesOf(7, 1, 5L));
  }

  @Test
  @Verifies("QRY-209")
  void manyRevisionsDoNotPileUp() {
    final PageSkipRegistry.Handle pages = PageSkipRegistry.handleFor("res/A");
    for (int revision = 1; revision <= 5_000; revision++) {
      pages.record(7, revision, revision, RoaringBitmap.bitmapOf(revision));
      assertArrayEquals(new int[] {revision}, pages.pagesOf(7, revision, revision), "the newest is always there");
      assertTrue(pages.size() <= PageSkipRegistry.Handle.MAX_SCANS);
    }
  }

  @Test
  void uninstallRemovesResource() {
    PageSkipRegistry.handleFor("res/X").record(1, 1, 1L, new RoaringBitmap());
    assertEquals(1, PageSkipRegistry.lookup("res/X").size());
    PageSkipRegistry.uninstall("res/X");
    assertNull(PageSkipRegistry.lookup("res/X"));
  }
}
