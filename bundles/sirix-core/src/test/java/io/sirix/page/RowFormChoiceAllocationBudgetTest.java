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
import java.util.function.IntFunction;
import java.util.stream.IntStream;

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

  /**
   * What the choice may allocate for a page that names overflow pages, below the top tier: the iterators of its
   * references, and where both forms are made the bitmap of their slots.
   */
  private static final long BYTES_FOR_REFERENCES = 112;
  private static final long BYTES_FOR_REFERENCES_IN_BOTH_FORMS = 312;

  /** The page of {@link #page(int, int)} with the names of three overflow pages. */
  private static KeyValueLeafPage pageWithOverflowPages(final int number, final int alike) {
    final KeyValueLeafPage page = page(number, alike);
    for (int i = 1; i <= 3; i++) {
      page.setPageReference(1_020L + i, new PageReference().setKey(4_096L * i));
    }
    return page;
  }

  /**
   * Objects of four records, with a text of its own in each. The last slots of the page are free.
   *
   * @param number tells the page from others: names that an object has for itself occur on no other page
   * @param alike one of so many objects has the names that the others like it have, the rest have names of their own; 0 for none
   */
  private static KeyValueLeafPage page(final int number, final int alike) {
    return page(number, alike, "");
  }

  private static KeyValueLeafPage page(final int number, final int alike, final String beginning) {
    final Random random = new Random(number);
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_020; slot += 4) {
      final long[] links = {slot, -1, -1, -1, -1};
      records.add(new RowRecordFixture(slot, 24, new long[] {5_000, slot + 4, slot == 0
          ? -1
          : slot - 4, slot + 1, slot + 3}, 3, 3, 0, 0, -1, 1, null));
      final boolean shared = alike > 0 && slot / 4 % alike == 0;
      for (int field = 1; field < 4; field++) {
        final int name = shared
            ? field
            : 1_000 + 1_020 * number + slot + field;
        records.add(new RowRecordFixture(slot + field, 50, links, 0, 0, name, name, -1, 1,
            RowRecordFixture.text(beginning + text(random))));
      }
    }
    return RowPageFixture.page(0, 9, records);
  }

  private static String text(final Random random) {
    final StringBuilder text = new StringBuilder(4);
    for (int i = 0; i < 4; i++) {
      text.append((char) ('!' + random.nextInt(90)));
    }
    return text.toString();
  }

  /** The bytes that writing the second half of the pages allocates; the first half warms up. */
  private static long allocated(final List<KeyValueLeafPage> pages, final @Nullable DocumentPageForms forms,
      final BytesOut<?> sink) {
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long before = 0;
    for (int i = 0; i < 2 * PAGES; i++) {
      if (i == PAGES) {
        before = counter.getThreadAllocatedBytes(thread);
      }
      final KeyValueLeafPage page = pages.get(i);
      sink.clear();
      page.setCompressedSegment(null);
      page.setDocumentPageForms(forms);
      PageKind.KEYVALUELEAFPAGE.serializePage(RowPageFixture.CONFIG, sink, page, SerializationType.DATA);
    }
    return counter.getThreadAllocatedBytes(thread) - before;
  }

  /** The forms of a store without a shape. */
  private static DocumentPageForms forms() {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    return new DocumentPageForms(() -> shapes, new Guess());
  }

  private static void check(final IntFunction<KeyValueLeafPage> page, final boolean rows, final boolean both,
      final long more) {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer(1 << 18);
    final List<KeyValueLeafPage> pages = IntStream.range(0, 2 * PAGES).mapToObj(page).toList();
    // The first pages pay for the shapes that several have, and the guess learns. Each page comes once to a store.
    try (ForcedForms counted = ForcedForms.counted()) {
      allocated(pages, forms(), sink);
      final long rowsBefore = ForcedForms.rowPages();
      final long bothBefore = ForcedForms.bothForms();
      allocated(pages, forms(), sink);
      final long rowPages = ForcedForms.rowPages() - rowsBefore;
      final long bothForms = ForcedForms.bothForms() - bothBefore;
      assertTrue(rows
          ? rowPages > PAGES
          : rowPages == 0, () -> "row pages: " + rowPages);
      assertTrue(both
          ? bothForms > PAGES
          : bothForms < PAGES, () -> "pages for which the row form was begun beside the slotted one: " + bothForms);
    }
    final long slotted = allocated(pages, null, sink);
    final long asked = allocated(pages, forms(), sink);
    System.out.println("bytes allocated for a page: slotted form " + slotted / PAGES + ", with the choice "
        + asked / PAGES + (rows
            ? " (rows)"
            : ""));
    if (rows) {
      assertTrue(asked < slotted, asked + " bytes for rows, " + slotted + " for the slotted form");
    } else {
      assertTrue(asked - slotted <= more * PAGES,
          () -> "the choice allocates " + (asked - slotted) / (double) PAGES + " bytes for a page");
    }
    pages.forEach(KeyValueLeafPage::close);
  }

  /** No object has a shape that another one has: the row form is given up after the first records. */
  @Test
  void aPageWithoutASharedShapeAllocatesAsBefore() {
    check(number -> page(number, 0), false, true, 0);
    check(number -> pageWithOverflowPages(number, 0), false, true, BYTES_FOR_REFERENCES);
  }

  /** One object in four has a shape that is known, which is enough to go on and not enough for rows. */
  @Test
  void aPageThatIsMadeInBothFormsAllocatesAsBefore() {
    check(number -> page(number, 4), false, true, 0);
    check(number -> pageWithOverflowPages(number, 4), false, true, BYTES_FOR_REFERENCES_IN_BOTH_FORMS);
  }

  /** Long texts that differ in a few letters: the body of the slotted form is small, and the texts alone make rows too large. */
  @Test
  void aPageThatABoundKeepsSlottedAllocatesAsBefore() {
    final String beginning = text(new Random(1)).repeat(12);
    check(number -> page(number, 1, beginning), false, false, 0);
  }

  @Test
  void aPageThatBecomesRowsAllocatesLess() {
    check(number -> page(number, 1), true, false, 0);
  }
}
