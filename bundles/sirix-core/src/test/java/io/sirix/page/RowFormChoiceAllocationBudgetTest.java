/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.DocumentPageForms.Guess;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-271: that a page is asked for its form allocates 0 bytes, whether a bound answers or both forms have
 * to be made, and a page that becomes a row page is written with fewer bytes allocated than in the slotted form.
 */
@Isolated
@Verifies("FMT-265")
@Verifies("FMT-271")
final class RowFormChoiceAllocationBudgetTest {

  private static final int PAGES = 200;

  /** Objects of four records, with a text of its own in each. */
  private static KeyValueLeafPage page(final int letters) {
    final Random random = new Random(7);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot += 4) {
      final long[] links = {slot, -1, -1, -1, -1};
      records.add(new RowRecordFixture(slot, 24, new long[] {5_000, slot + 4, slot == 0
          ? -1
          : slot - 4, slot + 1, slot + 3}, 3, 3, 0, 0, -1, 1, null));
      for (int field = 1; field < 4; field++) {
        records.add(new RowRecordFixture(slot + field, 50, links, 0, 0, field, field, -1, 1,
            RowRecordFixture.text(text(random, letters))));
      }
    }
    return RowPageFixture.page(0, 9, records);
  }

  private static String text(final Random random, final int letters) {
    final StringBuilder text = new StringBuilder(letters);
    for (int i = 0; i < letters; i++) {
      text.append((char) ('!' + random.nextInt(90)));
    }
    return text.toString();
  }

  /** The bytes that writing the page so many times allocates, after as many times to warm up. */
  private static long allocated(final KeyValueLeafPage page, final @Nullable DocumentPageForms forms,
      final BytesOut<?> sink, final int pages) {
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long before = 0;
    for (int i = -pages; i < pages; i++) {
      if (i == 0) {
        before = counter.getThreadAllocatedBytes(thread);
      }
      sink.clear();
      page.setCompressedSegment(null);
      page.setDocumentPageForms(forms);
      PageKind.KEYVALUELEAFPAGE.serializePage(RowPageFixture.CONFIG, sink, page, SerializationType.DATA);
    }
    return counter.getThreadAllocatedBytes(thread) - before;
  }

  private static void check(final KeyValueLeafPage page, final boolean rows, final boolean both) {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer(1 << 18);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final DocumentPageForms forms = new DocumentPageForms(() -> shapes, new Guess());
    final long rowPages;
    final long bothForms;
    // The first pages pay for their shapes, and the guess learns.
    try (ForcedForms counted = ForcedForms.counted()) {
      allocated(page, forms, sink, PAGES);
      rowPages = ForcedForms.rowPages();
      bothForms = ForcedForms.bothForms();
      allocated(page, forms, sink, PAGES);
      assertEquals(rows
          ? 2 * PAGES
          : 0, ForcedForms.rowPages() - rowPages, "row pages");
      assertEquals(both
          ? 2 * PAGES
          : 0, ForcedForms.bothForms() - bothForms, "pages that were made in both forms");
    }
    final long slotted = allocated(page, null, sink, PAGES);
    final long asked = allocated(page, forms, sink, PAGES);
    System.out.println("bytes allocated for a page: slotted form " + slotted / PAGES + ", with the choice "
        + asked / PAGES + (rows
            ? " (rows)"
            : ""));
    if (rows) {
      assertTrue(asked < slotted, asked + " bytes for rows, " + slotted + " for the slotted form");
    } else {
      assertEquals(slotted, asked, "the choice allocates");
    }
    page.close();
  }

  /** Whether a page of texts of so many letters takes the row form once its shapes are in the table. */
  private static boolean takesRows(final int letters) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer(1 << 18);
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final KeyValueLeafPage page = page(letters);
    allocated(page, new DocumentPageForms(() -> shapes, new Guess()), sink, 20);
    final boolean rows = sink.toByteArray()[0] == PageKind.ROW_PAGE.getID();
    page.close();
    return rows;
  }

  @Test
  void aPageThatABoundKeepsSlottedAllocatesAsBefore() {
    check(page(60), false, false);
  }

  @Test
  void aPageNearTheLimitAllocatesAsBefore() {
    int letters = 4;
    while (takesRows(letters)) {
      letters++;
    }
    check(page(letters), false, true);
  }

  @Test
  void aPageThatBecomesRowsAllocatesLess() {
    check(page(4), true, false);
  }
}
