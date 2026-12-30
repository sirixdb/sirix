/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.ShapeTable;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, <em>Work</em>: a scan of a store with row pages reads no more pages than one of a store
 * without, but for the shape table that opening it reads, and makes the slotted form of none.
 */
@Verifies("FMT-279")
@Isolated
final class RowScanWorkBudgetTest {

  private static final int RECORDS = 6_000;
  /** The table is one page, as one commit wrote all of its shapes. */
  private static final int READS_OF_THE_SHAPE_TABLE = 1;
  private static final String RECORD = RowScanStores.RECORD;
  private static final String[] SOURCE = {"[]"};
  private static final PredicateNode NOBODY = new PredicateNode.NumCmp("id", "gt", 1L << 40);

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
      "count(for $v in distinct-values(for $u in " + RECORD + " return $u.name) return $v)",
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
    final long expanded = ForcedForms.expandedPages();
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
    assertEquals(expanded, ForcedForms.expandedPages(), "a scan made the slotted form of a page");
  }

  /** How many slotted pages of records the last scan left in memory, which are those that it read whole. */
  private static long wholeSlottedPages() {
    return Databases.getGlobalBufferManager().getRecordPageCache().asMap().values().stream()
        .filter(page -> page.getIndexType() == IndexType.DOCUMENT && !page.holdsRows())
        .count();
  }

  private long wholeSlottedPagesAfter(final Path location, final String query) {
    RowScanStores.clearCaches();
    try (var store = BasicJsonDBStore.newBuilder().location(location).storageType(StorageType.FILE_CHANNEL).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        PrintWriter out = new PrintWriter(new StringWriter())) {
      new StringSerializer(out).serialize(new Query(chain, query).execute(context));
      return wholeSlottedPages();
    }
  }

  private static List<Arguments> chains() {
    final List<Arguments> all = new ArrayList<>();
    for (final VersioningType versioning : EnumSet.complementOf(EnumSet.of(VersioningType.FULL))) {
      for (int commits = 1; commits <= 3; commits++) {
        all.add(Arguments.of(versioning, commits));
      }
    }
    return all;
  }

  /** How many pages of records the last scan put together, from whatever they are made of. */
  private long wholePagesAfter(final Path location, final String query) {
    wholeSlottedPagesAfter(location, query);
    return Databases.getGlobalBufferManager().getRecordPageCache().asMap().values().stream()
        .filter(page -> page.getIndexType() == IndexType.DOCUMENT)
        .count();
  }

  /**
   * A few changed records on a page that stays slotted are often stored as rows. Such a page is counted by its columns as before,
   * and not put together.
   */
  @ParameterizedTest
  @MethodSource("chains")
  void fewRowsOnASlottedPageLeaveItsColumnsInUse(final VersioningType versioning, final int commits) {
    final Path slotted = directory.resolve("slotted");
    final Path both = directory.resolve("both");
    final Path other = directory.resolve("other");
    RowScanStores.writeChains(slotted, RECORDS, versioning, commits, _ -> false);
    RowScanStores.writeChains(both, RECORDS, versioning, commits, revision -> revision > 1);
    RowScanStores.writeChains(other, RECORDS, versioning, commits, revision -> revision < 2);
    for (final String query : List.of("count(for $u in " + RECORD + " where $u.id gt 700 return $u)",
        "count(for $u in " + RECORD + " where $u.name eq \"name 3\" return $u)",
        "count(for $u in " + RECORD + " where $u.id lt 900 and $u.name ne \"name 3\" return $u)",
        "sum(for $u in " + RECORD + " return $u.id)")) {
      final Work today = scan(slotted, query);
      final Work ofBoth = scan(both, query);
      final Work rowsFirst = scan(other, query);
      assertEquals(today.answer, ofBoth.answer, query);
      assertEquals(today.answer, rowsFirst.answer, query);
      assertTrue(ofBoth.cold <= today.cold + commits,
          query + " reads " + ofBoth.cold + " pages of both forms cold, and " + today.cold + " today");
      assertTrue(rowsFirst.cold <= today.cold + READS_OF_THE_SHAPE_TABLE + 1,
          query + " reads " + rowsFirst.cold + " pages of rows first cold, and " + today.cold + " today");
      final long whole = wholePagesAfter(slotted, query);
      final long wholeOfBoth = wholePagesAfter(both, query);
      // The compiler of the query has put the first page together, so the scan reads it by records, and its last one ends on the
      // second page.
      assertTrue(wholeOfBoth <= whole + 1,
          query + " puts " + wholeOfBoth + " pages of both forms together, and " + whole + " today");
    }
  }

  /**
   * A scan that asks one field takes it from the fragments, and what a newer one has hides what is older. The page is put together
   * for the one that comes back, so that it is not read again and again.
   */
  @ParameterizedTest
  @MethodSource("chains")
  void theFirstScanOfOneFieldPutsNoFragmentsTogether(final VersioningType versioning, final int commits) {
    final Path slotted = directory.resolve("slotted");
    RowScanStores.writeChains(slotted, RECORDS, versioning, commits, _ -> false);
    final Path rows = directory.resolve("rows");
    RowScanStores.writeChains(rows, RECORDS, versioning, commits, _ -> true);
    final Path rowsFirst = directory.resolve("first");
    RowScanStores.writeChains(rowsFirst, RECORDS, versioning, commits, revision -> revision < 2);
    final Path byTurns = directory.resolve("turns");
    RowScanStores.writeChains(byTurns, RECORDS, versioning, commits, revision -> (revision & 1) == 0);
    for (final String query : List.of("count(for $u in " + RECORD + " where $u.id gt 700 return $u)",
        "count(for $u in " + RECORD + " where $u.id lt 200 return $u)",
        "count(for $u in " + RECORD + " where $u.name eq \"name 3\" return $u)")) {
      final Work today = scan(slotted, query);
      final long whole = wholePagesAfter(slotted, query);
      for (final Path store : List.of(rows, rowsFirst, byTurns)) {
        final Work ofRows = scan(store, query);
        assertEquals(today.answer, ofRows.answer, store.getFileName() + ": " + query);
        assertTrue(ofRows.cold <= today.cold + commits + 1, // a segment of the shape table for each commit
            store.getFileName() + ": " + query + " reads " + ofRows.cold + " pages, and " + today.cold + " today");
        final long together = wholePagesAfter(store, query);
        assertTrue(together <= whole + 1,
            store.getFileName() + ": " + query + " puts " + together + " pages together, and " + whole + " today");
      }
    }
  }

  /**
   * A fragment that is damaged though its checksum is right fails the filter, which says what page it is. It fails again when somebody asks
   * again. The damage is in the last commit, because a transaction that comes later refuses the page itself.
   */
  @Test
  void aDamagedFragmentOfRowsFailsTheFilter() {
    final Path location = directory.resolve("damaged");
    RowScanStores.writeChains(location, RECORDS, VersioningType.INCREMENTAL, 2, new ForcedForms.Choice() {
      @Override
      public boolean takesRows(final long pageKey, final int revision) {
        return true;
      }

      @Override
      public byte[] image(final long pageKey, final int revision, final byte[] image, final ShapeTable shapes) {
        return pageKey == 5 && revision == 3
            ? ForcedForms.withDamagedLink(pageKey, image, shapes)
            : image;
      }
    });
    final String query = "count(for $u in " + RECORD + " where $u.id gt 700 return $u)";
    try (var store = BasicJsonDBStore.newBuilder().location(location).build();
        var context = SirixQueryContext.createWithJsonStore(store)) {
      for (int run = 0; run < 3; run++) {
        try (var chain = SirixCompileChain.createWithJsonStore(store)) {
          final RuntimeException refused =
              assertThrows(RuntimeException.class, () -> new Query(chain, query).evaluate(context));
          Throwable cause = refused;
          while (cause.getCause() != null) {
            cause = cause.getCause();
          }
          assertTrue(String.valueOf(cause.getMessage()).startsWith("Damaged row page 5: a link leads to node key -"),
              String.valueOf(cause));
        }
      }
      assertEquals(0, Databases.getGlobalBufferManager().getRecordPageCache().asMap().values().stream()
          .filter(page -> page.getPageKey() == 5 && page.getIndexType() == IndexType.DOCUMENT)
          .count(), "a damaged page stays in memory");
    }
  }

  /** A writer chooses the form of each page, so most stores with rows have slotted pages too, and those are not read whole. */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5})
  void aSlottedPageBesideRowsIsReadForItsColumnsOnly(final int others) {
    final Path slotted = directory.resolve("slotted");
    final Path mixed = directory.resolve("mixed");
    RowScanStores.writeSlotted(slotted, RECORDS);
    RowScanStores.writeMixed(mixed, RECORDS, others);
    for (final String query : List.of("sum(for $u in " + RECORD + " return $u.id)",
        "max(for $u in " + RECORD + " return $u.id)",
        "count(for $u in " + RECORD + " where $u.id gt 700 return $u)")) {
      final Work today = scan(slotted, query);
      final Work ofBoth = scan(mixed, query);
      assertEquals(today.answer, ofBoth.answer, query);
      assertTrue(ofBoth.cold <= today.cold + READS_OF_THE_SHAPE_TABLE,
          query + " reads " + ofBoth.cold + " pages of both forms cold, and " + today.cold + " today");
      final long whole = wholeSlottedPagesAfter(slotted, query);
      final long wholeBesideRows = wholeSlottedPagesAfter(mixed, query);
      assertTrue(wholeBesideRows <= whole,
          query + " reads " + wholeBesideRows + " slotted pages beside rows whole, and " + whole + " of a store without rows");
    }
  }

  /** A kernel of the executor, which a query reaches in a plan of its own only. */
  @FunctionalInterface
  private interface Kernel {
    Sequence run(SirixVectorizedExecutor executor);
  }

  /**
   * What a scan takes from lanes. The keys of groups are not made of decimals and times in lanes, and a filter of several fields
   * looks for the few records it is left with by their names, so none of them is here with all of its work.
   */
  private static Map<String, Kernel> kernelsOfOneField() {
    final PredicateNode number = new PredicateNode.NumCmp("id", "gt", 700L);
    final Map<String, Kernel> kernels = new LinkedHashMap<>();
    for (final String field : List.of("id", "name", "own", "on", "at")) {
      kernels.put("different " + field, executor -> executor.executeCountDistinct(null, SOURCE, field));
    }
    for (final String field : List.of("id", "name", "on")) {
      kernels.put("groups of " + field, executor -> executor.executeGroupByCount(null, SOURCE, field));
    }
    for (final String field : List.of("id", "price")) {
      kernels.put("sum of " + field, executor -> executor.executeAggregate(null, SOURCE, "sum", field));
    }
    kernels.put("count of a filter", executor -> executor.executePredicateCount(null, SOURCE, number));
    kernels.put("groups of the field of a filter", executor -> executor.executeGroupByCountMulti(null, SOURCE,
        new String[] {"id"}, new String[] {"id"}, "count", number));
    kernels.put("sum of nobody", executor -> executor.executePredicateAggregate(null, SOURCE, NOBODY, "sum", "id"));
    return kernels;
  }

  private static Map<String, Kernel> kernelsOfSeveralFields() {
    final PredicateNode two =
        new PredicateNode.And(List.of(new PredicateNode.NumCmp("id", "gt", 700L), new PredicateNode.BoolRef("on")));
    final Map<String, Kernel> kernels = new LinkedHashMap<>();
    kernels.put("count of a filter of two fields", executor -> executor.executePredicateCount(null, SOURCE, two));
    kernels.put("groups of nobody", executor -> executor.executePredicateGroupByCount(null, SOURCE, NOBODY, "name"));
    kernels.put("two keys of nobody", executor -> executor.executeGroupByCountMulti(null, SOURCE,
        new String[] {"name", "on"}, new String[] {"name", "on"}, "count", NOBODY));
    return kernels;
  }

  private static long pagesInMemory(final Predicate<KeyValueLeafPage> which) {
    return Databases.getGlobalBufferManager().getRecordPageCache().asMap().values().stream()
        .filter(page -> page.getIndexType() == IndexType.DOCUMENT && which.test(page))
        .count();
  }

  /**
   * A record whose object starts on the page in front is read by itself, which is one for a page, or two if the filter has two fields.
   * All others are in lanes, where a scan reads a few words for each at most, and none of them is looked for.
   */
  @Test
  void aKernelReadsNoRecordOfALaneByItself() {
    final Path rows = directory.resolve("rows");
    RowScanStores.writeRows(rows, RECORDS);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(rows.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r")) {
      final Map<String, Kernel> all = new LinkedHashMap<>(kernelsOfOneField());
      all.putAll(kernelsOfSeveralFields());
      all.forEach((what, kernel) -> {
        Databases.getGlobalBufferManager().clearAllCaches();
        for (int run = 0; run < 3; run++) {
          final long lookups = EngineWorkCounters.ROW_LOOKUPS.read();
          final long words = EngineWorkCounters.ROW_PAGE_LONGS.read();
          final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 1, 1);
          try {
            kernel.run(executor);
          } finally {
            executor.close();
          }
          final long lookedFor = EngineWorkCounters.ROW_LOOKUPS.read() - lookups;
          final long read = EngineWorkCounters.ROW_PAGE_LONGS.read() - words;
          final long pages = pagesInMemory(KeyValueLeafPage::holdsRows);
          assertTrue(pages > 20, pages + " pages of rows for the " + what);
          assertTrue(lookedFor <= 3 * pages, "the " + what + " looks for " + lookedFor + " records in " + pages + " pages");
          if (!kernelsOfSeveralFields().containsKey(what)) {
            assertTrue(read <= 4 * RECORDS, "the " + what + " reads " + read + " words of " + RECORDS + " records");
            // Which kernel can answer is asked of the first page that has the field.
            assertTrue(pagesInMemory(ForcedForms::isSearchedByName) <= 1, "the " + what + " looks for the records of a name");
          }
        }
      });
    }
  }

  /** Few texts for all records, texts that hardly repeat, and times in runs. */
  private static String texts(final int records) {
    final StringBuilder json = new StringBuilder(records * 80);
    for (int i = 0; i < records; i++) {
      json.append(i == 0
          ? '['
          : ',').append("{\"name\":\"name ").append(i % 3).append("\",\"own\":\"");
      if (i % 50 != 0) {
        json.append("text ").append(i * 7_919L % 100_003);
      }
      json.append("\",\"at\":\"2024-03-").append(10 + i / 7 % 20).append("\"}");
    }
    return json.append(']').toString();
  }

  /**
   * A kernel that counts the texts of a field has all records when it is through, if each of them has a text. It MUST know that, for
   * who does not trust its answer reads the store again.
   */
  @Test
  void groupsOfTextsGoThroughEachPageOnce() {
    final int records = 3_000;
    try (final ForcedForms _ = ForcedForms.on((_, _) -> true)) {
      RowScanStores.write(directory, texts(records), VersioningType.FULL, 0, true);
    }
    clearCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r")) {
      for (final String field : List.of("name", "own", "at")) {
        for (int run = 0; run < 3; run++) { // the places of the values are written on the way
          final long lookups = EngineWorkCounters.ROW_LOOKUPS.read();
          final long words = EngineWorkCounters.ROW_PAGE_LONGS.read();
          final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 1, 1);
          try {
            assertNotNull(executor.executeGroupByCount(null, SOURCE, field));
          } finally {
            executor.close();
          }
          final long lookedFor = EngineWorkCounters.ROW_LOOKUPS.read() - lookups;
          final long read = EngineWorkCounters.ROW_PAGE_LONGS.read() - words;
          final long pages = pagesInMemory(KeyValueLeafPage::holdsRows);
          assertTrue(pages > 10, pages + " pages of rows");
          assertTrue(lookedFor <= pages, "groups of " + field + " look for " + lookedFor + " records in " + pages + " pages");
          if (run > 0) {
            // For a page its head, the shape and the codes of a lane; a text of its own is one word more.
            final long most = 40 * pages + ("own".equals(field)
                ? records
                : 0);
            assertTrue(read <= most, "groups of " + field + " read " + read + " words and not " + most);
          }
        }
      }
      // The kernel for keys of any type has the texts of a dictionary from the lanes as well.
      final long lookups = EngineWorkCounters.ROW_LOOKUPS.read();
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 1, 1);
      try {
        final String[] name = {"name"};
        assertNotNull(executor.executeGroupByCountMulti(null, SOURCE, name, name, "count", null));
      } finally {
        executor.close();
      }
      final long lookedFor = EngineWorkCounters.ROW_LOOKUPS.read() - lookups;
      assertTrue(lookedFor <= pagesInMemory(KeyValueLeafPage::holdsRows), "it looks for " + lookedFor + " records");
    }
  }

  private static long slottedPagesWithout(final Predicate<KeyValueLeafPage> column) {
    return Databases.getGlobalBufferManager().getRecordPageCache().asMap().values().stream()
        .filter(page -> page.getIndexType() == IndexType.DOCUMENT && !page.holdsRows() && !column.test(page))
        .count();
  }

  /**
   * Pages of slots are read as before there were rows. One of several fragments has no stored columns; the first scan that wants one makes it
   * for all that follow, and who goes from record to record does not.
   */
  @Test
  void aScanOfSlotsUsesTheirColumns() {
    RowScanStores.writeChains(directory, RECORDS, VersioningType.INCREMENTAL, 2, _ -> false);
    final Map<String, Kernel> ofTexts = Map.of("different names",
        executor -> executor.executeCountDistinct(null, SOURCE, "name"), "groups of names",
        executor -> executor.executeGroupByCount(null, SOURCE, "name"));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r")) {
      ofTexts.forEach((what, kernel) -> {
        Databases.getGlobalBufferManager().clearAllCaches();
        ask(session, kernel, what);
        final long pages = slottedPagesWithout(_ -> false);
        final long without = slottedPagesWithout(page -> page.getStringRegionPayload() != null);
        assertTrue(pages > 20, what + " left " + pages + " pages");
        assertTrue(without <= 1, what + " did not use the column of " + without + " of " + pages + " pages");
      });
      // The largest number of a page says that none of its records pass, and then nobody has to look at their names.
      Databases.getGlobalBufferManager().clearAllCaches();
      ask(session, executor -> executor.executePredicateCount(null, SOURCE,
          new PredicateNode.And(List.of(NOBODY, new PredicateNode.StrEq("name", "name 3")))), "a filter that nobody passes");
      final int name;
      try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
        name = cursor.keyForName("name");
      }
      final long pages = slottedPagesWithout(_ -> false);
      final long notSearched = slottedPagesWithout(page -> ForcedForms.isSearchedByName(page, name));
      assertTrue(pages > 20 && notSearched >= pages - 1, (pages - notSearched) + " of " + pages + " pages were searched");
    }
  }

  private static void ask(final JsonResourceSession session, final Kernel kernel, final String what) {
    final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 3, 1);
    try {
      assertNotNull(kernel.run(executor), what);
    } finally {
      executor.close();
    }
  }
}
