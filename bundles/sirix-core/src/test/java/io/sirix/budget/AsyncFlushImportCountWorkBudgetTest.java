/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountCorpora;
import io.sirix.counts.CountModel;
import io.sirix.index.IndexType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-907 (count maintenance work), for the import mode the query stores use by default: a write
 * transaction that rotates a storage epoch every 512 records and writes it out in the background
 * ({@link AfterCommitState#KEEP_OPEN_ASYNC_FLUSH}), on a resource with counts and without hashes.
 *
 * <p>
 * The counted work is the engine's own {@code durableDocumentRecordReads}: document records the
 * writer reads back from a page it has already written out. Count maintenance stores what an epoch
 * collected before that epoch's pages leave the intent log, so no imported record is read back for
 * its count, whatever the import's size: the figure is zero for N objects and for 4N.
 *
 * <p>
 * Positive control, so that the zero is not a counter nobody increments: after the import, and
 * before its commit, the same writer reads 512 records of a page an early epoch wrote out, and the
 * counter sees each of those reads. The imported content is then read after a cold reopen and its
 * counts are exact against a walk that reads no stored count.
 */
@Isolated
final class AsyncFlushImportCountWorkBudgetTest {

  /** Objects of the small import; each is four counted records, so N spans about 39 epochs. */
  private static final int N = 5_000;

  /** The stores' default epoch length in records. */
  private static final int EPOCH_RECORDS = 512;

  /** First key of the third document record page (1,024 records a page). */
  private static final long CONTROL_FIRST_KEY = 2_048;

  private static final WorkCounter RECORDS_READ_BACK = WorkCounter.alwaysOn("durableDocumentRecordReads",
      "one document record read from a page the writer had already written out",
      StorageEpochTestSupport::durableDocumentRecordReads);

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0}")
  @EnumSource(CountModel.class)
  @DisplayName("TXN-907: an async-flush import reads no imported record back from storage to store its count")
  void importReadsNoRecordBackForItsCount(final CountModel model) throws Exception {
    importAndCheck(model, N, model + "-n");
    importAndCheck(model, 4 * N, model + "-4n");
  }

  private void importAndCheck(final CountModel model, final int items, final String name) throws Exception {
    final Path database =
        model.create(Files.createDirectories(temporary.resolve(name)), CountModel.Settings.COUNTS_NONE);
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = model.writer(session, EPOCH_RECORDS, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      final String corpus = CountCorpora.arrayOfObjects(model, items);
      final WorkCapture.Captured<Integer> imported = WorkCapture.of(RECORDS_READ_BACK).call(() -> {
        model.importAsFirstChild(writer, corpus);
        return StorageEpochTestSupport.rotatedEpochs(writer);
      });
      assertTrue(imported.result() >= items / 256,
          name + ": the import rotated an epoch about every 512 records, was " + imported.result());
      imported.work()
              .assertZero(RECORDS_READ_BACK,
                  "count maintenance read imported records back from storage instead of storing an epoch's counts"
                      + " while its records were still in the intent log");

      // Positive control: one epoch's worth of records from the third record page, which an early
      // epoch wrote out and no later insert touched (the first page stays in the intent log, because
      // it holds the top-level container every insert modifies).
      final WorkCapture.Captured<Integer> control = WorkCapture.of(RECORDS_READ_BACK).call(() -> {
        int records = 0;
        for (long key = CONTROL_FIRST_KEY; key < CONTROL_FIRST_KEY + EPOCH_RECORDS; key++) {
          if (writer.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1) != null) {
            records++;
          }
        }
        return records;
      });
      assertEquals(EPOCH_RECORDS, control.result(), name + ": records of the control page");
      control.work()
             .assertExactly(RECORDS_READ_BACK, EPOCH_RECORDS,
                 "the counter must see every record the writer reads back from a written page");
      writer.commit();
    }
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      model.assertExact(reader, name + ": the imported content read back");
    }
  }
}
