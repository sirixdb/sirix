package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.transfer.HistoryExport;
import io.sirix.transfer.HistoryImport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.sirix.budget.EngineWorkCounters.REPLAY;
import static io.sirix.budget.EngineWorkCounters.REPLAY_FALLBACK_PAGES;
import static io.sirix.budget.EngineWorkCounters.REPLAY_RECORD_VISITS;
import static io.sirix.budget.EngineWorkCounters.REPLAY_STAGED_RECORDS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An export and an import cost the first revision once and every later one what it changed, never
 * the size of the document again, and a load of any size holds a bounded number of pages.
 */
@Isolated
final class HistoryTransferWorkBudgetTest {

  private static final String RESOURCE = "resource";
  private static final int CHANGES = 10;

  /**
   * A changed number touches its record page and the first one, which holds the array and the
   * document; the node histories have the same two. Each holds 1,024 records and is read in both
   * revisions. Measured: 5,949 to 6,154 records, 9 to 10 pages and 712 to 720 bytes, the same for
   * 8,192 and 32,768 elements.
   */
  private static final long VISITS_PER_CHANGE = 7_000;
  private static final long PAGES_PER_CHANGE = 12;
  private static final long BYTES_PER_CHANGE = 1_000;

  @TempDir
  Path directory;

  @AfterEach
  void clear() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
    Databases.clearGlobalCaches();
  }

  /** An array of numbers, and then one number changed in each revision. */
  private Path write(final int elements, final int changes, final VersioningType versioning) {
    final Path database = directory.resolve("source-" + elements + "-" + changes);
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (var opened = Databases.openJsonDatabase(database)) {
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .versioningApproach(versioning)
                                                 .hashType(HashType.ROLLING)
                                                 .storeNodeHistory(true)
                                                 .build());
      try (var session = opened.beginResourceSession(RESOURCE); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + "0,".repeat(elements - 1) + "0]"),
            JsonNodeTrx.Commit.NO);
        writer.commit();
        for (int change = 1; change <= changes; change++) {
          assertTrue(writer.moveTo((long) elements * change / (CHANGES + 1)));
          writer.setNumberValue(change);
          writer.commit();
        }
      }
    }
    return database;
  }

  private static WorkReport exportWork(final Path source, final ByteArrayOutputStream out) throws Exception {
    Databases.clearGlobalCaches();
    try (var database = Databases.openJsonDatabase(source)) {
      return WorkCapture.of(REPLAY).run(() -> new HistoryExport(database).write(out));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-602")
  void aLaterRevisionCostsWhatItChangedAndNotTheDocument(final VersioningType versioning) throws Exception {
    for (final int elements : new int[] {8_192, 32_768}) {
      final var first = new ByteArrayOutputStream();
      final var all = new ByteArrayOutputStream();
      final var firstWork = exportWork(write(elements, 0, versioning), first);
      final var allWork = exportWork(write(elements, CHANGES, versioning), all);

      final long visits = (allWork.of(REPLAY_RECORD_VISITS) - firstWork.of(REPLAY_RECORD_VISITS)) / CHANGES;
      final long pages = (allWork.of(REPLAY_FALLBACK_PAGES) - firstWork.of(REPLAY_FALLBACK_PAGES)) / CHANGES;
      final long bytes = (all.size() - first.size()) / CHANGES;
      final String what = versioning + ", " + elements + " elements: per change " + visits + " records, " + pages
          + " pages, " + bytes + " bytes";
      assertTrue(firstWork.of(REPLAY_RECORD_VISITS) >= elements, "the counter must see the first revision read");
      assertTrue(visits > 0 && visits <= VISITS_PER_CHANGE, what);
      assertTrue(pages > 0 && pages <= PAGES_PER_CHANGE, what);
      assertTrue(bytes <= BYTES_PER_CHANGE, what);
    }
  }

  @Test
  @Verifies("FMT-603")
  void anImportStagesOnlyTheRecordsARevisionChanged() throws Exception {
    final int elements = 8_192;
    final var export = new ByteArrayOutputStream();
    exportWork(write(elements, CHANGES, VersioningType.SLIDING_SNAPSHOT), export);

    final var work = WorkCapture.of(REPLAY)
                                .run(() -> new HistoryImport(new ByteArrayInputStream(export.toByteArray())).into(
                                    directory.resolve("copy")));

    // The number, the array above it and the document; the first load stages nothing.
    work.assertExactly(REPLAY_STAGED_RECORDS, 3L * CHANGES, "a revision must stage its changed records only");
  }

  @Test
  @Verifies("FMT-603")
  void aLoadHoldsABoundedNumberOfPagesWhateverItsSize() throws Exception {
    final var export = new ByteArrayOutputStream();
    exportWork(write(65_536, 0, VersioningType.SLIDING_SNAPSHOT), export);
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    final Path copy = directory.resolve("copy");
    Databases.createJsonDatabase(new DatabaseConfiguration(copy));
    try (var database = Databases.openJsonDatabase(copy)) {
      final var in = new PageCounter(export.toByteArray(), () -> database.beginResourceSession(RESOURCE));

      new HistoryImport(in).into(database);

      assertTrue(in.epochs >= 3, "test setup: the load needs several epochs, had " + in.epochs);
      assertTrue(in.most > 0 && in.most <= 2 * StorageEpochTestSupport.IMPORT_BOUND,
          "pages held while loading: " + in.most);
      final var again = new ByteArrayOutputStream();
      new HistoryExport(database).write(again);
      assertArrayEquals(export.toByteArray(), again.toByteArray());
    }
  }

  @FunctionalInterface
  private interface Sessions {
    JsonResourceSession open();
  }

  /** Looks at the writer of the import whenever it reads on. */
  private static final class PageCounter extends InputStream {
    private final ByteArrayInputStream in;
    private final Sessions sessions;
    private int calls;
    private int most;
    private int epochs;

    PageCounter(final byte[] export, final Sessions sessions) {
      in = new ByteArrayInputStream(export);
      this.sessions = sessions;
    }

    @Override
    public int read() {
      return in.read();
    }

    @Override
    public int read(final byte[] target, final int offset, final int length) {
      // The resource exists from the second chunk on; a chunk is a few lines.
      if (calls++ > 2) {
        sessions.open().getNodeTrx().ifPresent(writer -> {
          most = Math.max(most, StorageEpochTestSupport.liveLogEntries(writer));
          epochs = Math.max(epochs, StorageEpochTestSupport.rotatedEpochs(writer));
        });
      }
      return in.read(target, offset, Math.min(length, 2_048));
    }
  }

  @Test
  @Verifies("FMT-601")
  void changesAreCheaperThanACopyOfEveryRevision() throws Exception {
    final int elements = 8_192;
    final Path source = write(elements, CHANGES, VersioningType.SLIDING_SNAPSHOT);
    final var export = new ByteArrayOutputStream();
    exportWork(source, export);
    final var one = new ByteArrayOutputStream();
    exportWork(write(elements, 0, VersioningType.SLIDING_SNAPSHOT), one);
    // Measured: 1,348,272 bytes, against 14,752,628 for eleven copies.
    assertTrue(export.size() < one.size() * 1.1, "changes: " + export.size() + ", first: " + one.size());
  }

  /** The tracker of open revisions has a slot for every open reader of the process. */
  @Test
  void anExportHoldsTwoRevisionsOpenAtMost() throws IOException {
    final Path source = write(100, CHANGES, VersioningType.SLIDING_SNAPSHOT);
    final var tracker = Databases.getGlobalEpochTracker();
    final List<Integer> lags = new ArrayList<>();
    final var sampling = new OutputStream() {
      private int revision;

      @Override
      public void write(final int value) {
        throw new AssertionError("an export writes whole buffers");
      }

      @Override
      public void write(final byte[] bytes, final int offset, final int length) {
        for (final String line : new String(bytes, offset, length, StandardCharsets.UTF_8).split("\n")) {
          if (line.startsWith("{\"revision\":")) {
            revision = Integer.parseInt(line.substring(12, line.indexOf(',')));
          }
        }
        lags.add(revision - tracker.minActiveRevision());
      }
    };
    try (var database = Databases.openJsonDatabase(source)) {
      new HistoryExport(database).write(sampling);
    }
    assertTrue(lags.size() > CHANGES, "test setup: every revision is handed over at its check, not " + lags.size());
    assertTrue(lags.stream().mapToInt(Integer::intValue).max().orElseThrow() <= 1, lags.toString());
  }
}
