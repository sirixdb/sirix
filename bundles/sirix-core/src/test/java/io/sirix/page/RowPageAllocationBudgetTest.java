/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-271: writing a page in the row form, with the choice, and giving back all its records allocate
 * 0 bytes, whatever the page has. The page here is full: 1,024 records in 256 rows, with numbers,
 * times, texts of a dictionary and texts of the rows.
 */
@Isolated
@Verifies("FMT-271")
final class RowPageAllocationBudgetTest {

  private static final int OPERATIONS = 300;

  private static KeyValueLeafPage fullPage() {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 1_024; slot += 4) {
      final long[] links = {slot, -1, -1, -1, -1};
      records.add(new RowRecordFixture(slot, 24, new long[] {5_000, slot + 4, slot == 0
          ? -1
          : slot - 4, slot + 1, slot + 3}, 3, 3, 0, 0,
          -1, slot / 100, null));
      records.add(new RowRecordFixture(slot + 1, 49, links, 0, 0, 1, 1, -1, slot / 100,
          RowRecordFixture.number(3, slot * 1_000L)));
      records.add(new RowRecordFixture(slot + 2, 50, links, 0, 0, 2, 2, -1, slot / 100, RowRecordFixture.text(
          slot % 8 == 0
              ? "2024-02-29T10:11:12Z"
              : "word " + slot % 3)));
      records.add(new RowRecordFixture(slot + 3, 50, links, 0, 0, 3, 3, -1, slot / 100,
          RowRecordFixture.text("own text " + slot)));
    }
    return RowPageFixture.page(0, 9, records);
  }

  @Test
  void writingAPageAllocatesNothing() throws Exception {
    final KeyValueLeafPage page = fullPage();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer(1 << 16);
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "writing a row page",
        OPERATIONS, 3, (operations, plantedObjects) -> {
          long bytes = 0;
          for (int i = 0; i < operations; i++) {
            sink.clear();
            if (RowFormChoice.write(sink, RowPageFixture.CONFIG, page, 7, shapes, RowPageRoundTrip.ALWAYS, 0) != null) {
              return -1;
            }
            bytes += sink.writePosition();
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return bytes;
        });
    assertEquals(sink.writePosition() * OPERATIONS, windows.results()[0]);
    page.close();
  }

  @Test
  void givingBackAllRecordsAllocatesNothing() throws Exception {
    final KeyValueLeafPage page = fullPage();
    final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
    final byte[] stored = RowPageRoundTrip.encode(RowPageFixture.CONFIG, page, shapes);
    final ShapeTable table = shapes.table();
    final RowPageImage image = RowPageCheck.check(stored, table);
    final byte[] recordBytes = new byte[2_048];
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "the records of a row page", OPERATIONS, 3, (operations, plantedObjects) -> {
          long bytes = 0;
          for (int i = 0; i < operations; i++) {
            final RowPageDecoder decoder = image.decode(table);
            for (int next = 0; next < decoder.records(); next++) {
              bytes += decoder.writeRecord(next, recordBytes);
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return bytes;
        });
    long expected = 0;
    for (int slot = 0; slot < 1_024; slot++) {
      expected += PageLayout.getDirDataLength(page.getSlottedPage(), slot);
    }
    assertEquals(expected * OPERATIONS, windows.results()[0]);
    page.close();
  }
}
