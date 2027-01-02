/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** FMT-261, the room that the shapes of a page take while it is written: a thread keeps it for its later pages, so it grows only for shapes that need it. */
@Verifies("FMT-261")
final class RowSplitterTest {

  private static final int ELEMENT = 1;

  /** So many elements without namespaces and attributes, side by side and of one path. */
  private static RowRecords elements(final int count) {
    final RowRecords records = new RowRecords();
    records.count = count;
    for (int recordIndex = 0; recordIndex < count; recordIndex++) {
      records.kind[recordIndex] = ELEMENT;
      records.slot[recordIndex] = recordIndex;
      for (final long[] links : records.link) {
        links[recordIndex] = RowRecords.NO_LINK;
      }
      records.link[RowRecords.PARENT][recordIndex] = 5_000;
      records.qualified().start(recordIndex, -1, -1);
    }
    return records;
  }

  @Test
  void aPageWithOneShapeTakesNoMoreRoomWhereverItsRowsAre() {
    final RowSplitter rows = new RowSplitter();
    final long[] room = rows.shapes.entries;
    rows.split(elements(RowRecords.SLOTS));
    assertEquals(RowRecords.SLOTS / 4, rows.rows);
    assertEquals(1, rows.shapes.size);
    assertSame(room, rows.shapes.entries);
    assertEquals(4, rows.shapes.records(0));
    assertEquals(4, Arrays.stream(rows.firstRecord, 0, 2).sum());
  }
}
