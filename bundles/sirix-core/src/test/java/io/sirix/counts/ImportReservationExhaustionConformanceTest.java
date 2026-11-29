/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.counts.CountReference.Position;
import org.junit.jupiter.api.AfterEach;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-904's exhaustion path (ImportReservationExhaustionConformance of the Verify entry): a tiny
 * pin reservation, legal nesting and distinct record pages for parent and child containers. The
 * fixture forces eviction before inserting another child, before inserting a sibling after a nested
 * close (every level of {@link CountCorpora#chain} closes and is followed by a sibling), before
 * frontier hash correction (ROLLING relinks the closed child) and before close and commit stamping
 * (auto-commits publish intermediate revisions). It also runs the parallel importer and a raised
 * nesting limit.
 *
 * <p>
 * The import must succeed, with counts against the TXN-901 oracle and ROLLING hashes against
 * one-at-a-time insertion of each revision's prefix, in every intermediate revision and after cold
 * reopen. Every exhaustion re-read must appear in the work counter and in the one WARN summary,
 * with the exhaustion depth. No read schedule or numeric re-read bound is asserted. A fitting
 * import of the same corpus must show zero re-reads and no warning.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 3 ({@link CountSteps#STREAMING}).
 */
@Isolated
final class ImportReservationExhaustionConformanceTest {

  private static final String TINY = "1";

  @TempDir
  Path temporary;

  @AfterEach
  void restore() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
        for (final int autoCommit : new int[] {0, 5_000}) {
          cases.add(Arguments.of(model, settings, autoCommit));
        }
      }
    }
    return cases.stream();
  }

  /** Imports the chain at the host anchor; returns the database. */
  private Path importChain(final CountModel model, final CountModel.Settings settings, final int autoCommit,
      final @Nullable String reservation, final String name, final boolean exhausted) throws Exception {
    final Path database = model.create(Files.createDirectories(temporary.resolve(name)), settings);
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    final CountSeam.ThrowingRunnable body = () -> {
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        try (final NodeTrx writer = session.beginNodeTrx()) {
          model.importAsFirstChild(writer, CountReference.host(model));
          writer.commit();
        }
        try (final NodeTrx writer = model.writer(session, autoCommit, AfterCommitState.KEEP_OPEN);
            final ImportProbe probe = ImportProbe.start()) {
          CountReference.moveToHostAnchor(writer);
          model.importAsFirstChild(writer, CountCorpora.chain(model, 12, 1_200));
          writer.commit();
          if (exhausted) {
            probe.assertExhaustedAndReported(name);
          } else {
            probe.assertFits(name);
          }
          model.assertExact(writer, name + ": after import and commit");
        }
      }
    };
    if (reservation == null) {
      body.run();
    } else {
      CountSeam.withProperty(CountSeam.RESERVATION_PROPERTY, reservation, body);
    }
    StorageEpochTestSupport.setPlainTransactionBound(0);
    return database;
  }

  @ParameterizedTest(name = "{0} {1} autoCommit={2}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-904", "TXN-905", "TXN-907"})
  @DisplayName("TXN-904: a tiny reservation still imports exactly, in every revision, and reports every re-read once")
  void tinyReservationImportsExactlyAndReports(final CountModel model, final CountModel.Settings settings,
      final int autoCommit) throws Exception {
    CountSeam.requireDiagnostics("TXN-904");
    final String name = "tiny-" + model + "-" + settings + "-" + autoCommit;
    final Path database = importChain(model, settings, autoCommit, TINY, name, true);
    model.assertEveryRevisionExactAfterColdReopen(database, name);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final int head = session.getMostRecentRevisionNumber();
      assertTrue(autoCommit == 0 || head > 2, "auto-commits published intermediate revisions");
      for (int revision = 2; revision <= head; revision++) {
        CountReference.assertRevisionEqualsOneAtATime(model, settings, database, revision, Position.FIRST_CHILD,
            temporary.resolve(name + "-ref"));
      }
    }
  }

  @ParameterizedTest(name = "{0} {1} autoCommit={2}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-904", "TXN-907"})
  @DisplayName("TXN-904: the same import with the full reservation makes zero re-reads and logs no warning")
  void fittingImportMakesZeroReReads(final CountModel model, final CountModel.Settings settings, final int autoCommit)
      throws Exception {
    CountSeam.requireDiagnostics("TXN-904");
    final String name = "fit-" + model + "-" + settings + "-" + autoCommit;
    final Path database = importChain(model, settings, autoCommit, null, name, false);
    model.assertEveryRevisionExactAfterColdReopen(database, name);
  }

  @Test
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-904", "TXN-903"})
  @DisplayName("TXN-904: the parallel importer with a tiny reservation and 4 workers imports exactly and reports")
  void parallelImportWithATinyReservation() throws Exception {
    CountSeam.requireDiagnostics("TXN-904");
    final Path database = CountModel.JSON.create(temporary, CountModel.Settings.COUNTS_NONE);
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    CountSeam.withProperty(CountSeam.RESERVATION_PROPERTY, TINY, () -> {
      try (final Database<?> db = CountModel.JSON.open(database);
          final ResourceSession<?, ?> session = CountModel.JSON.session(db);
          final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx();
          final ImportProbe probe = ImportProbe.start()) {
        ParallelBulkJsonImporter.assemble(writer, new StringReader(CountCorpora.chain(CountModel.JSON, 12, 1_200)),
            4096, 4);
        writer.commit();
        probe.assertExhaustedAndReported("parallel import");
        CountModel.JSON.assertExact(writer, "parallel import with a tiny reservation");
      }
    });
    CountModel.JSON.assertEveryRevisionExactAfterColdReopen(database, "parallel tiny");
  }

  @Test
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-904")
  @DisplayName("TXN-904: with a raised nesting limit a deeper import exhausts the tiny reservation and stays exact")
  void raisedNestingLimitWithATinyReservation() throws Exception {
    CountSeam.requireDiagnostics("TXN-904");
    for (final CountModel model : CountModel.values()) {
      final Path database = model.create(Files.createDirectories(temporary.resolve("raised-" + model)),
          CountModel.Settings.COUNTS_ROLLING);
      StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
      ImportPinReservationConformanceTest.withNestingLimit(model, 300,
          () -> CountSeam.withProperty(CountSeam.RESERVATION_PROPERTY, TINY, () -> {
            try (final Database<?> db = model.open(database);
                final ResourceSession<?, ?> session = model.session(db);
                final NodeTrx writer = session.beginNodeTrx();
                final ImportProbe probe = ImportProbe.start()) {
              model.importAsFirstChild(writer, CountCorpora.chain(model, 280, 40));
              writer.commit();
              probe.assertExhaustedAndReported("raised limit");
              model.assertExact(writer, "raised limit, tiny reservation");
            }
          }));
      StorageEpochTestSupport.setPlainTransactionBound(0);
      model.assertEveryRevisionExactAfterColdReopen(database, "raised limit");
    }
  }
}
