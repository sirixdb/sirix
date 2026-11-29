/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.counts.CountCorpora;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountReference;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import io.sirix.counts.ImportProbe;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-907 clause 4 (streaming import re-read budget), on FILE_CHANNEL, for JSON and XML, cold: an
 * import of at least eight times the storage-epoch intent-log bound, including its commit, loads
 * from storage only the document record pages holding the affected chain from the insertion parent
 * through the document root and its boundary records. The allowance covers the whole import,
 * skipped-root forests included. Within the reservation the import makes zero re-reads for
 * structural, count or hash work, including frontier correction and commit stamping, and its page
 * loads have no term in the import's size (N and 4N load the same pages), with hashing off and with
 * ROLLING.
 *
 * <p>
 * Positive control: reading the imported content back after a cold reopen loads at least one page
 * per storage epoch the import spilled, so the page counter sees the work it bounds. The
 * tiny-reservation case must exercise and count re-reads while preserving exact counts and hashes
 * against one-at-a-time insertion; no schedule or numeric bound is promised for it.
 *
 * <p>
 * Page loads are the seam counter {@link CountSeam#pageReads()}; re-reads of written pages are the
 * engine's {@code durableDocumentRecordReads} and the seam's {@code importReReads}
 * ({@link ImportProbe}).
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 3 ({@link CountSteps#STREAMING}).
 */
@Isolated
final class StreamingImportReReadBudgetTest {

  private static final int N = 25_000;

  @TempDir
  Path temporary;

  @AfterEach
  void restore() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  /** What one import cost. */
  record Cost(long pageLoads, int epochs, long readBackLoads) {
  }

  private Cost importCost(final CountModel model, final CountModel.Settings settings, final int items,
      final boolean forest, final String name) throws Exception {
    final Path database = model.create(Files.createDirectories(temporary.resolve(name)), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, CountReference.host(model));
      writer.commit();
    }
    final String corpus = CountCorpora.arrayOfObjects(model, items);
    Databases.clearGlobalCaches();
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    final long loads;
    final int epochs;
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      CountReference.moveToHostAnchor(writer);
      try (final ImportProbe probe = ImportProbe.start()) {
        final long before = CountSeam.pageReads();
        if (forest && model == CountModel.JSON) {
          ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(JsonShredder.createStringReader(corpus),
              JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
        } else {
          model.importAsFirstChild(writer, corpus);
        }
        epochs = StorageEpochTestSupport.rotatedEpochs(writer);
        writer.commit();
        loads = CountSeam.pageReads() - before;
        probe.assertFits(name);
      }
    }
    StorageEpochTestSupport.setPlainTransactionBound(0);
    Databases.clearGlobalCaches();
    final long readBack;
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final long before = CountSeam.pageReads();
      model.assertExact(reader, name + ": the imported content read back");
      readBack = CountSeam.pageReads() - before;
    }
    return new Cost(loads, epochs, readBack);
  }

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
        for (final boolean forest : model == CountModel.JSON
            ? new boolean[] {false, true}
            : new boolean[] {false}) {
          cases.add(Arguments.of(model, settings, forest));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} forest={2}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-907", "TXN-904"})
  @DisplayName("TXN-907 clause 4: an import loads only the affected chain's and boundary pages, independent of size")
  void importLoadsOnlyTheChainAndBoundaryPages(final CountModel model, final CountModel.Settings settings,
      final boolean forest) throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final Cost small = importCost(model, settings, N, forest, model + "-" + settings + "-" + forest + "-n");
    final Cost large = importCost(model, settings, 4 * N, forest, model + "-" + settings + "-" + forest + "-4n");
    assertTrue(small.epochs() >= 8, "the import wrote at least eight storage-epoch bounds, was " + small.epochs());
    // The host anchor's chain: the insertion parent at depth 3 through the document root (4 records),
    // plus the left and right boundary records; each may sit on its own page.
    final long allowance = 4 + 2;
    assertTrue(small.pageLoads() <= allowance && large.pageLoads() <= allowance,
        "only the affected chain and boundary pages may be loaded: " + small.pageLoads() + ", " + large.pageLoads());
    assertEquals(small.pageLoads(), large.pageLoads(), "page loads have no term in the import's size");
    assertTrue(small.readBackLoads() >= small.epochs() && small.readBackLoads() > allowance,
        "positive control: reading the content back loads the spilled pages, " + small.readBackLoads());
  }

  static Stream<Arguments> tinyCases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
        cases.add(Arguments.of(model, settings));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("tinyCases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-907", "TXN-904"})
  @DisplayName("TXN-907 clause 4: a tiny reservation exercises and counts re-reads and stays exact against the reference")
  void tinyReservationCountsReReadsAndStaysExact(final CountModel model, final CountModel.Settings settings)
      throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final Path database =
        model.create(Files.createDirectories(temporary.resolve("tiny-" + model + settings)), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, CountReference.host(model));
      writer.commit();
    }
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    CountSeam.withProperty(CountSeam.RESERVATION_PROPERTY, "1", () -> {
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx();
          final ImportProbe probe = ImportProbe.start()) {
        CountReference.moveToHostAnchor(writer);
        final String corpus = CountCorpora.chain(model, 12, 1_200);
        model.importAsFirstChild(writer, corpus);
        writer.commit();
        probe.assertExhaustedAndReported("tiny reservation");
        assertTrue(probe.durableReReads() > 0 || CountSeam.importReReads() > 0,
            "structural and metadata re-reads are exercised");
      }
    });
    StorageEpochTestSupport.setPlainTransactionBound(0);
    model.assertEveryRevisionExactAfterColdReopen(database, "tiny reservation");
    CountReference.assertRevisionEqualsOneAtATime(model, settings, database, 2, CountReference.Position.FIRST_CHILD,
        temporary.resolve("tiny-ref-" + model + settings));
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      ((NodeCursor) reader).moveToDocumentRoot();
      assertTrue(reader.getDescendantCount() > 12 * 1_200, "the whole chain arrived");
    }
  }
}
