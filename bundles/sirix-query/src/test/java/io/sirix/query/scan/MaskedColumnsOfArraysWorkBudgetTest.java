/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.access.Databases;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.io.StorageType;
import io.sirix.io.fault.PageReadCounts;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.jspecify.annotations.Nullable;

import java.nio.file.Files;
import java.util.Map;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-208, rules 7 and 10: a selection of records in which every one has a value is answered from the
 * index without reading the path summary; one that holds a record without a value asks the summary for
 * arrays, and a record with an array is never answered from the index. The flags of repeated names
 * (QRY-940) are another question to the same summary; it is asked before anything is counted here.
 */
@Isolated
@Verifies("QRY-208")
final class MaskedColumnsOfArraysWorkBudgetTest {

  private static final String RES = "masked.jn";
  private static final String[] SOURCE = {"[]"};
  private static final String[] FIELDS = {"n", "v"};

  private QryFixture fixture;

  @BeforeEach
  void create() throws Exception {
    fixture = new QryFixture(Files.createTempDirectory("sirix-qry-masked-"), "qry-masked-db",
        VersioningType.SLIDING_SNAPSHOT, StorageType.FILE_CHANNEL, true, false);
  }

  @AfterEach
  void drop() {
    fixture.drop();
  }

  @Test
  void recordsWithValuesNeedNoPathSummary() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":3,\"v\":9},{\"n\":4}]");

    final Answer values = ask(0, 1);

    assertEquals(2, values.rows());
    assertEquals(0, values.read().getOrDefault("PathSummaryPage", 0), () -> values.read().toString());
  }

  /** QRY-940: the flags of repeated names are read once for each revision, whatever is asked later. */
  @Test
  void theFlagsOfRepeatedNamesAreReadOnce() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":3,\"v\":9}]");
    Databases.clearGlobalCaches();
    try (PageReadCounts counts = PageReadCounts.install();
        BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RES)) {
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1);
      try {
        counts.take();
        askForRepeatedNames(executor, FIELDS);
        assertEquals(1, counts.take().get("PathSummaryPage"));

        askForRepeatedNames(executor, FIELDS);
        assertEquals(Map.of(), counts.take());
      } finally {
        executor.close();
      }
    }
  }

  /** The column itself says that it holds something else than numbers, so the summary is not read. */
  @Test
  void aColumnWithAnArrayIsRefusedForEverySelectionWithoutThePathSummary() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":2,\"v\":[7]},{\"n\":3,\"v\":9},{\"n\":4}]");

    final Answer values = ask(0, 2);

    assertNull(values.rows());
    assertEquals(0, values.read().getOrDefault("PathSummaryPage", 0), () -> values.read().toString());
  }

  @Test
  void aRecordWithAnArrayIsNotAnswered() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":2,\"v\":[7]},{\"n\":3,\"v\":9},{\"n\":4}]");

    assertNull(ask(1).rows());
    assertNull(ask(0, 1, 2).rows());
  }

  /** The index does not say why a record has no value, and the summary knows an array of another one. */
  @Test
  void aRecordWithoutTheMemberIsLikeOneWithAnArrayIfThereIsOne() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":2,\"v\":[7]},{\"n\":3,\"v\":9},{\"n\":4}]");

    assertNull(ask(0, 3).rows());
  }

  @Test
  void aRecordWithoutTheMemberIsAnsweredWhereNoneHoldsAnArray() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":3,\"v\":9},{\"n\":4}]");

    final Answer missing = ask(0, 2);

    assertEquals(2, missing.rows());
    assertTrue(missing.read().getOrDefault("PathSummaryPage", 0) > 0, () -> missing.read().toString());
  }

  /** Two columns lack a value, and each needs the answer of the summary. */
  @Test
  void allColumnsShareOneReaderOfThePathSummary() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":3,\"v\":9},{\"w\":4}]");

    final Answer values = ask(0, 1);
    final Answer missing = ask(0, 2);

    assertEquals(2, missing.rows());
    assertEquals(values.readers() + 1, missing.readers());
  }

  /** All records, which the caller names by giving no keys. */
  @Test
  void allRecordsAreAnsweredUnlessOneHoldsAnArray() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":3,\"v\":9},{\"n\":4,\"v\":2}]");
    assertEquals(3, askAll().rows());

    update("append json {\"n\":5,\"v\":[6]} into $doc");
    assertNull(askAll().rows());
  }

  @Test
  void anArrayUnderTheFirstFieldCountsToo() throws Exception {
    store("[{\"n\":1,\"v\":5},{\"n\":[3],\"v\":9}]");
    assertNull(askAll().rows());
  }

  /** A field may be a chain of names; an array under another member of the same name is not its own. */
  @Test
  void aFieldBelowAnotherOneHasItsOwnArrays() throws Exception {
    store("[{\"m\":{\"v\":5}},{\"m\":{\"w\":1},\"v\":[7]},{\"m\":{\"v\":8}}]", "'/[]/m/v'", "'long'");
    assertEquals(2, ask(new String[] {"m/v"}, keys(0, 1)).rows());

    update("append json {\"m\":{\"v\":[9]}} into $doc");
    assertNull(ask(new String[] {"m/v"}, keys(0, 2)).rows());
    assertNull(ask(new String[] {"m/v"}, keys(0, 1)).rows());
  }

  /** A record of the first row group needs nothing of the later ones, which the last commits wrote. */
  @Test
  void aSelectionReadsItsOwnRowGroupsOnly() throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 3000; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"n\":").append(i).append(",\"v\":").append(i * 7919L % 100003).append('}');
    }
    store(json.append(']').toString());
    for (int i = 0; i < 3; i++) {
      update("append json {\"n\":5,\"v\":" + i + "} into $doc");
    }

    final Answer first = ask(0);

    assertEquals(1, first.rows());
    assertEquals(4, first.read().get("OverflowPage"), () -> first.read().toString());
  }

  /** What was read for the answer goes back to the pool if the summary cannot be read. */
  @Test
  void aSelectionThatIsNotAnsweredHoldsNothing() throws Exception {
    store("[{\"v\":\"a\"},{\"v\":\"b\"},{\"v\":\"c\"},{\"n\":4}]", "'/[]/v'", "'string'");
    final String[] field = {"v"};
    final long[] withValues = keys(0, 2);
    final long[] withoutOne = keys(0, 3);
    Databases.clearGlobalCaches();
    ProjectionIndexRegistry.clear();
    try (PageReadCounts counts = PageReadCounts.install();
        BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RES)) {
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1);
      try {
        final FrameSlotAllocator pool = (FrameSlotAllocator) Allocators.getInstance();
        final long before = pool.getActiveMemoryBytes();
        final long held;
        try (MaskedColumns columns = executor.maskedColumns(SOURCE, withValues, field, true)) {
          assertEquals(2, requireNonNull(columns).rows());
          held = pool.getActiveMemoryBytes();
        }
        final long afterwards = pool.getActiveMemoryBytes();
        assertTrue(held > afterwards, before + " " + held + " " + afterwards);
        Databases.clearGlobalCaches(); // The flags of repeated names have brought the page.
        counts.refuse("PathSummaryPage");

        assertNull(executor.maskedColumns(SOURCE, withoutOne, field, true));

        // The summary is read with the names and with its first page, whose frames the caches keep.
        Databases.clearGlobalCaches();
        final long empty = pool.getActiveMemoryBytes();
        assertNull(executor.maskedColumns(SOURCE, withoutOne, field, true));
        Databases.clearGlobalCaches();
        assertEquals(empty, pool.getActiveMemoryBytes());
      } finally {
        executor.close();
      }
    }
  }

  /** How many rows the index answered, or nothing if it declined, the pages read for it, and the readers opened. */
  private record Answer(@Nullable Long rows, Map<String, Integer> read, int readers) {
  }

  private void store(final String json) throws Exception {
    store(json, "'/[]/n','/[]/v'", "'long','long'");
  }

  private void store(final String json, final String paths, final String types) throws Exception {
    fixture.store(RES, json);
    update("let $made := jn:create-projection-index($doc, '/[]', (" + paths + "), (" + types
        + ")) return sdb:commit($doc)");
  }

  private void update(final String change) throws Exception {
    final String source = fixture.src(RES);
    final String document = source.substring(0, source.length() - 2);
    QryRows.update(fixture, "let $doc := " + document + (change.startsWith("let ")
        ? " "
        : " return ") + change);
  }

  /** Ask for both members of the records at the given positions, with nothing in memory. */
  private Answer ask(final int... positions) throws Exception {
    return ask(FIELDS, keys(positions));
  }

  private Answer askAll() throws Exception {
    return ask(FIELDS, (long[]) null);
  }

  private long[] keys(final int... positions) throws Exception {
    final long[] keys = new long[positions.length];
    try (BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RES);
        var reader = session.beginNodeReadOnlyTrx()) {
      for (int i = 0; i < keys.length; i++) {
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        reader.moveToFirstChild();
        for (int step = 0; step < positions[i]; step++) {
          reader.moveToRightSibling();
        }
        keys[i] = reader.getNodeKey();
      }
    }
    return keys;
  }

  private Answer ask(final String[] fields, final long @Nullable [] keys) throws Exception {
    Databases.clearGlobalCaches();
    ProjectionIndexRegistry.clear();
    try (PageReadCounts counts = PageReadCounts.install();
        BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RES)) {
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1);
      try {
        askForRepeatedNames(executor, fields);
        counts.take();
        counts.takeReaders();
        final int open = counts.openReaders();
        final Long rows = rowsOf(executor, keys, fields);
        assertEquals(open, counts.openReaders(), "a question leaves no reader open");
        return new Answer(rows, counts.take(), counts.takeReaders());
      } finally {
        executor.close();
      }
    }
  }

  /** A selection of no record asks for the flags and nothing else. What was read for them leaves the caches again. */
  private static void askForRepeatedNames(final SirixVectorizedExecutor executor, final String[] fields) {
    assertNull(executor.maskedColumns(SOURCE, new long[0], fields));
    Databases.clearGlobalCaches();
    ProjectionIndexRegistry.clear();
  }

  private static @Nullable Long rowsOf(final SirixVectorizedExecutor executor, final long @Nullable [] keys,
      final String[] fields) {
    try (MaskedColumns columns = executor.maskedColumns(SOURCE, keys, fields)) {
      return columns == null
          ? null
          : columns.rows();
    }
  }
}
