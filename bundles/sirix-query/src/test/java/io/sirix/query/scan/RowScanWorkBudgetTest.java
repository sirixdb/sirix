/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.io.StorageType;
import io.sirix.page.RowPagesInStores;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-274, <em>Work</em>: a scan of a store with row pages reads no more pages than one of a store
 * without, but for the shape table that opening it reads, and makes the slotted form of none.
 */
@Verifies("FMT-274")
@Isolated
final class RowScanWorkBudgetTest {

  private static final int RECORDS = 6_000;
  /** The table is one page, as one commit wrote all of its shapes. */
  private static final int READS_OF_THE_SHAPE_TABLE = 1;
  private static final String RECORD = RowScanStores.RECORD;

  private static final List<String> SCANS = List.of("count(for $u in " + RECORD + " where $u.id gt 700 return $u)",
      "count(for $u in " + RECORD + " where $u.name eq \"name 3\" and $u.price lt 50.5 return $u)",
      "count(for $u in " + RECORD + " where contains($u.own, \"77\") return $u)",
      "count(for $u in " + RECORD + " where $u.at ge \"2024-03-20\" return $u)",
      "count(for $u in " + RECORD + " where $u.absent eq 1 return $u)", "sum(for $u in " + RECORD + " return $u.id)",
      "max(for $u in " + RECORD + " return $u.price)", "sum(for $u in " + RECORD + " where $u.on return $u.id)",
      "for $u in " + RECORD + " let $n := $u.name group by $n order by $n return {\"n\":$n,\"c\":count($u)}",
      "for $u in " + RECORD + " where $u.id gt 9 let $n := $u.name group by $n order by $n "
          + "return {\"n\":$n,\"s\":sum($u.id)}",
      "count(for $v in distinct-values(for $u in " + RECORD + " return $u.own) return $v)",
      "for $u in " + RECORD + " where $u.id lt 4000 order by $u.price descending, $u.id return $u.id");

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    RowScanStores.clearCaches();
  }

  private record Work(String answer, long cold, long warm) {
  }

  private static Work scan(final Path location, final String query) {
    RowScanStores.clearCaches();
    final long[] reads = new long[2];
    String answer = null;
    try (var store = BasicJsonDBStore.newBuilder().location(location).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store)) {
      for (int run = 0; run < 2; run++) {
        final StringWriter text = new StringWriter();
        final long before = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
        // The executor of a chain keeps the results of its queries, so the second run needs one of its own
        // to scan.
        try (var chain = SirixCompileChain.createWithJsonStore(store); PrintWriter out = new PrintWriter(text)) {
          new StringSerializer(out).serialize(new Query(chain, query).execute(context));
        }
        reads[run] = EngineWorkCounters.SCRATCH_READ_BORROWS.read() - before;
        if (run == 1) {
          assertEquals(answer, text.toString(), query);
        }
        answer = text.toString();
      }
    }
    return new Work(answer, reads[0], reads[1]);
  }

  @Test
  void aScanReadsNoMorePagesFromRowsThanFromSlots() {
    final Path slotted = directory.resolve("slotted");
    final Path rows = directory.resolve("rows");
    RowScanStores.writeSlotted(slotted, RECORDS);
    RowScanStores.writeRows(rows, RECORDS);
    final long expanded = RowPagesInStores.expandedPages();
    for (final String query : SCANS) {
      final Work today = scan(slotted, query);
      final Work ofRows = scan(rows, query);
      assertEquals(today.answer, ofRows.answer, query);
      assertTrue(today.cold > RECORDS / 200, "the control reads only " + today.cold + " pages for " + query);
      assertTrue(ofRows.cold <= today.cold + READS_OF_THE_SHAPE_TABLE,
          query + " reads " + ofRows.cold + " pages of rows cold, and " + today.cold + " today");
      assertTrue(ofRows.warm <= today.warm,
          query + " reads " + ofRows.warm + " pages of rows warm, and " + today.warm + " today");
    }
    assertEquals(expanded, RowPagesInStores.expandedPages(), "a scan made the slotted form of a page");
  }
}
