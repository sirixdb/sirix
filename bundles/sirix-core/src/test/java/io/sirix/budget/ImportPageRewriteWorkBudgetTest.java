/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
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
import io.sirix.page.PageSectionDiag;
import io.sirix.page.PageWriteTestSupport;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-701: an import in storage epochs writes its record pages once. The same content written by
 * one transaction that never ends an epoch tells how many record pages there are; what the epochs
 * write beyond that is pages that were changed again after they had been written, and stays in the
 * file as space nobody can use. Their number must not grow with the import.
 */
@Isolated
@Verifies("TXN-701")
final class ImportPageRewriteWorkBudgetTest {

  /** Objects of the small import, each of four records. */
  private static final int N = 10_000;

  /**
   * The automatic commit of the stores, which is what makes an import keep its counts with every
   * insert. Without one they are stored in a pass after the import, which changes every page once
   * more.
   */
  private static final int STORE_AUTO_COMMIT = 262_144 << 2;

  /**
   * An epoch leaves out half of the 16 pages the log may hold; each may have been written once
   * before.
   */
  private static final int MOST_REWRITTEN = StorageEpochTestSupport.IMPORT_BOUND / 2;

  private static final WorkCounter RECORD_PAGES =
      WorkCounter.gated("recordPagesWritten", "one record page whose bytes went to the data file",
          PageWriteTestSupport::recordPagesWritten, "-Dsirix.pageSectionDiag=true", () -> PageSectionDiag.ENABLED);

  @TempDir
  Path temporary;

  @ParameterizedTest
  @EnumSource(CountModel.class)
  void anImportWritesItsRecordPagesOnce(final CountModel model) throws Exception {
    RECORD_PAGES.requireLive();
    importTwice(model, N, 4);
    importTwice(model, 4 * N, 16);
  }

  /** An epoch that began with a full log would end at once, and so would every one after it. */
  @Test
  void anEpochBeginsWithRoomForNewPages() {
    for (int indexRoots = 0; indexRoots <= StorageEpochTestSupport.IMPORT_BOUND; indexRoots++) {
      final int open = StorageEpochTestSupport.openPageLimit(indexRoots);
      assertTrue(open <= MOST_REWRITTEN, indexRoots + " index roots leave " + open + " pages open");
      assertTrue(open <= 0 || indexRoots + open <= StorageEpochTestSupport.IMPORT_BOUND * 3 / 4,
          indexRoots + " index roots and " + open + " open pages");
    }
    assertEquals(MOST_REWRITTEN, StorageEpochTestSupport.openPageLimit(0));
  }

  private void importTwice(final CountModel model, final int objects, final int leastEpochs) throws Exception {
    final long pages = written(model, objects, AfterCommitState.KEEP_OPEN, 0);
    final long written = written(model, objects, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, leastEpochs);
    assertTrue(pages >= objects * 4 / 1_024, "the content has " + pages + " record pages");
    assertTrue(written >= pages, "every page is written: " + written + " of " + pages);
    assertTrue(written <= pages + MOST_REWRITTEN,
        objects + " objects make " + pages + " record pages, and the epochs wrote " + written);
  }

  /** Imports the objects and answers the record pages that went to the file. */
  private long written(final CountModel model, final int objects, final AfterCommitState mode, final int leastEpochs)
      throws Exception {
    final Path database = model.create(Files.createDirectories(temporary.resolve(model + "-" + objects + "-" + mode)),
        CountModel.Settings.COUNTS_NONE);
    Databases.clearGlobalCaches();
    final long written;
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = model.writer(session, leastEpochs == 0
            ? 0
            : STORE_AUTO_COMMIT, mode)) {
      final long before = RECORD_PAGES.read();
      model.importAsFirstChild(writer, CountCorpora.arrayOfObjects(model, objects));
      final int epochs = StorageEpochTestSupport.rotatedEpochs(writer);
      writer.commit();
      written = RECORD_PAGES.read() - before;
      if (leastEpochs == 0) {
        assertEquals(0, epochs, "the undivided transaction ends no epoch");
      } else {
        assertTrue(epochs >= leastEpochs, "the import ended " + epochs + " epochs");
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      model.assertExact(reader, mode + ": the imported content read back");
    }
    return written;
  }
}
