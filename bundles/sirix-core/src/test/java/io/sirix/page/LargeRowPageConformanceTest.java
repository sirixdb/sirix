/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowPageOpener;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272: a page that is in the cache can be read, and given back, by any thread, also one that needs more memory
 * than the largest page frame. A page gets that large by the texts that are written out behind its body (FMT-278),
 * by the bodies of its fragments, and by the room that a long body is read with.
 */
@Isolated
@Verifies("FMT-272")
@Verifies("FMT-278")
final class LargeRowPageConformanceTest {

  private static final long LARGEST_FRAME = FrameSlotAllocator.SIZE_CLASSES[FrameSlotAllocator.SIZE_CLASSES.length - 1];

  private static void onAnotherThread(final Runnable work) throws InterruptedException, ExecutionException {
    final FutureTask<Void> task = new FutureTask<>(work, null);
    final Thread thread = new Thread(task, "another reader");
    thread.start();
    task.get();
    thread.join();
  }

  private static String text(final Random random, final int length, final char first, final int letters) {
    final StringBuilder text = new StringBuilder(length);
    for (int i = 0; i < length; i++) {
      text.append((char) (first + random.nextInt(letters)));
    }
    return text.toString();
  }

  /** Objects with one long text that stays as it is, and with texts of 128 lower-case letters. */
  private static List<RowRecordFixture> objects(final int objects, final int longText, final int packed) {
    final Random random = new Random(11);
    final int width = packed + 2;
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < objects * width; slot += width) {
      records.add(new RowRecordFixture(slot, 24, new long[] {5_000, slot + width, slot == 0
          ? -1
          : slot - width, slot + 1, slot + (long) width - 1}, (long) width - 1, width - 1, 0, 0, -1, 1, null));
      for (int field = 1; field < width; field++) {
        records.add(new RowRecordFixture(slot + field, 50, new long[] {slot, -1, -1, -1, -1}, 0, 0, field, field, -1, 1,
            RowRecordFixture.text(field == 1
                ? text(random, longText, '!', 90)
                : text(random, 128, 'a', 26))));
      }
    }
    return records;
  }

  private static void requireRecords(final RowPage page, final List<RowRecordFixture> records) {
    final RowRecord reader = new RowRecord();
    for (final RowRecordFixture fixture : records) {
      RowPageReaderPropertyTest.requireRecord(page, reader, fixture, 0);
    }
  }

  private static KeyValueLeafPage open(final List<RowRecordFixture> records, final ShapeAppender shapes) {
    final byte[] image = RowPageReaderConformanceTest.image(0, records, shapes);
    return RowPageReaderPropertyTest.open(image, shapes.table());
  }

  /** The body has less than the largest frame, and not with its texts. */
  @Test
  void textsThatAreWrittenOutCanExceedTheLargestFrame() throws InterruptedException, ExecutionException {
    final List<RowRecordFixture> records = objects(102, 1_000, 8);
    final long before = Allocators.getInstance().getSlabBytes();
    final KeyValueLeafPage page = open(records, new ShapeAppender(ShapeTable.EMPTY));
    final RowPage rows = page.rows();
    assertNotNull(rows);
    assertTrue(rows.bodyBytes(0) < LARGEST_FRAME * 9 / 10, "body of " + rows.bodyBytes(0) + " bytes");
    assertTrue(rows.usedBytes() > LARGEST_FRAME, rows.usedBytes() + " bytes");
    requireRecords(rows, records);
    onAnotherThread(() -> requireRecords(rows, records));
    onAnotherThread(page::close);
    assertEquals(before, Allocators.getInstance().getSlabBytes(), "the page was not given back");
  }

  /** A long body without packed texts is read to a place with room for its table. */
  @Test
  void aLongBodyIsReadByAnotherThread() throws InterruptedException, ExecutionException {
    final List<RowRecordFixture> records = objects(230, 950, 0);
    final long before = Allocators.getInstance().getSlabBytes();
    final KeyValueLeafPage page = open(records, new ShapeAppender(ShapeTable.EMPTY));
    final RowPage rows = page.rows();
    assertNotNull(rows);
    assertTrue(RowPageOpener.frameBytes(rows.bodyBytes(0)) > LARGEST_FRAME, "body of " + rows.bodyBytes(0) + " bytes");
    onAnotherThread(() -> requireRecords(rows, records));
    onAnotherThread(page::close);
    assertEquals(before, Allocators.getInstance().getSlabBytes(), "the page was not given back");
  }

  /** The bodies of a merged page have more than the largest frame together. */
  @Test
  void aMergeCanExceedTheLargestFrame() throws InterruptedException, ExecutionException {
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final List<RowRecordFixture> records = objects(102, 1_000, 0);
    final long before = Allocators.getInstance().getSlabBytes();
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    final List<RowPage> fragments = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      final KeyValueLeafPage page = open(records, shapes);
      pages.add(page);
      fragments.add(page.rows());
    }
    // Each fragment has a third of the rows, which are two slots wide.
    final long[] live = new long[3 * 16];
    for (final RowRecordFixture fixture : records) {
      final int slot = fixture.slot();
      live[slot / 2 % 3 * 16 + (slot >>> 6)] |= 1L << slot;
    }
    final RowPage merged = RowPageOpener.current().merge(fragments, shapes.table(), live);
    assertNotNull(merged);
    assertEquals(3, merged.fragments());
    assertTrue(merged.usedBytes() > LARGEST_FRAME, merged.usedBytes() + " bytes");
    onAnotherThread(() -> requireRecords(merged, records));
    onAnotherThread(merged::close);
    pages.forEach(KeyValueLeafPage::close);
    assertEquals(before, Allocators.getInstance().getSlabBytes(), "the page was not given back");
  }
}
