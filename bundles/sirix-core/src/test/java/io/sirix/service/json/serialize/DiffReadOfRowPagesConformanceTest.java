/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.json.serialize;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.page.RowPagesSwitch;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.page.RowPagesInStores;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-274, rule 1: the difference of two revisions finds the records that did not change by
 * comparing the rows of two pages, so it reads no more records than on a store in the slotted form,
 * and makes the slotted form of no page.
 */
@Verifies("FMT-274")
@Isolated
final class DiffReadOfRowPagesConformanceTest extends CoreDiffReadFixture {

  private static final int RECORDS = 700;
  private static final int[][] PAIRS = {{1, 2}, {2, 3}, {3, 4}, {1, 4}};

  private static String document() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? "{"
          : ",{")
          .append("\"id\":")
          .append(i)
          .append(",\"name\":\"name ")
          .append(i % 7)
          .append("\",\"at\":\"2024-03-0")
          .append(1 + i % 9)
          .append("\",\"price\":")
          .append(i)
          .append(".25,\"on\":")
          .append(i % 2 == 0)
          .append('}');
    }
    return json.append(']').toString();
  }

  /** Without hashes, for a resource that has them has no row pages. */
  private void write(final String resource) {
    history(resource, HashType.NONE, true, document(), writer -> {
      at(writer, 300, 0);
      writer.setNumberValue(-1);
      at(writer, 301, 1);
      writer.setStringValue("another");
      writer.commit();
      at(writer, 400);
      writer.remove();
      at(writer, 600, 4);
      writer.setBooleanValue(false);
      writer.commit();
      at(writer, 10, 3);
      writer.setNumberValue(7);
      writer.commit();
    });
    Databases.clearGlobalCaches();
  }

  /**
   * Without the comparison with the counter of the engine. Here pages have slotted fragments beside
   * their rows, and a move of a cursor to a record of such a fragment counts twice there.
   */
  private CoreDiffRead.Response readOfMergedPages(final int oldRevision, final int newRevision) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath());
        final JsonResourceSession session = database.beginResourceSession("rows");
        final JsonNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(oldRevision);
        final JsonNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(newRevision)) {
      return CoreDiffRead.serialize(before, after, "db", "rows", new CoreDiffRead.Request());
    }
  }

  /** Rows in every revision, in the odd ones, in the even ones. */
  @ParameterizedTest
  @ValueSource(ints = {-1, 1, 0})
  void theDifferenceIsReadFromTheRows(final int rest) throws Exception {
    write("slotted");
    final long rowPages = RowPagesInStores.rowPages();
    try (final RowPagesSwitch _ = RowPagesSwitch.on((_, revision) -> rest < 0 || revision % 2 == rest)) {
      write("rows");
    }
    assertTrue(RowPagesInStores.rowPages() > rowPages + 1, "too few row pages: " + RowPagesInStores.declined());
    final long expanded = RowPagesInStores.expandedPages();
    for (final int[] pair : PAIRS) {
      final CoreDiffRead.Response slotted = read("slotted", pair[0], pair[1], new CoreDiffRead.Request()).result();
      final CoreDiffRead.Response rows = rest == 0
          ? readOfMergedPages(pair[0], pair[1])
          : read("rows", pair[0], pair[1], new CoreDiffRead.Request()).result();
      final String name = pair[0] + ".." + pair[1];
      assertEquals(slotted.body().replace("\"slotted\"", "\"rows\""), rows.body(), name);
      assertTrue(rows.work().reads() <= slotted.work().reads(),
          name + " reads " + rows.work().reads() + " records from rows, " + slotted.work().reads() + " from slots");
    }
    assertEquals(expanded, RowPagesInStores.expandedPages(), "a page made its slotted form");
  }
}
