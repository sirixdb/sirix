/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.access.Databases;
import io.sirix.api.json.JsonResourceSession;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-208, rules 7 and 10: a selection of records in which every one has a value is answered from the
 * index without reading the path summary; one that holds a record without a value asks the summary for
 * arrays, and a record with an array is never answered from the index.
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
    store("[{\"n\":1,\"v\":5},{\"n\":2,\"v\":[7]},{\"n\":3,\"v\":9},{\"n\":4}]");

    final Answer values = ask(0, 2);

    assertEquals(2, values.rows());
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

  /** How many rows the index answered, or nothing if it declined, the pages read for it, and the readers opened. */
  private record Answer(@Nullable Long rows, Map<String, Integer> read, int readers) {
  }

  private void store(final String json) throws Exception {
    fixture.store(RES, json);
    final String source = fixture.src(RES);
    final String document = source.substring(0, source.length() - 2);
    QryRows.update(fixture, "let $doc := " + document + " let $made := jn:create-projection-index($doc, '/[]', "
        + "('/[]/n','/[]/v'), ('long','long')) return sdb:commit($doc)");
  }

  /** Ask for both members of the records at the given positions, with nothing in memory. */
  private Answer ask(final int... positions) throws Exception {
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
    Databases.clearGlobalCaches();
    ProjectionIndexRegistry.clear();
    try (PageReadCounts counts = PageReadCounts.install();
        BasicJsonDBStore store = fixture.newStore();
        JsonResourceSession session = store.lookup(fixture.db()).getDatabase().beginResourceSession(RES)) {
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 1);
      try {
        counts.take();
        counts.takeReaders();
        try (MaskedColumns columns = executor.maskedColumns(SOURCE, keys, FIELDS)) {
          return new Answer(columns == null
              ? null
              : columns.rows(), counts.take(), counts.takeReaders());
        }
      } finally {
        executor.close();
      }
    }
  }
}
