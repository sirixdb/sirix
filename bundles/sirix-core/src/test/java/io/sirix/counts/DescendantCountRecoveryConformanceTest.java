/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.Databases;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TXN-906 (rollback, crash and revert carry counts with their records): counts live only in
 * document and path-summary records, so rollback, an abandoned transaction, crash recovery and
 * revert need no count-specific mechanism, and an unpublished transaction's counts are never
 * visible afterwards, even when its count-bearing pages were spilled by storage epochs or flushed
 * after an exhausted TXN-904 reservation.
 *
 * <p>
 * The crash cases fork a writer and SIGKILL it, like
 * {@code io.sirix.crash.CrashRecoveryInjectionTest}, and are opt-in with
 * {@code -Dsirix.crash.run=true} as that harness is. The tiny-reservation variants wait for TXN-904
 * (step 3); the rest for step 2.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103).
 */
@Isolated
final class DescendantCountRecoveryConformanceTest {

  /** A storage-epoch bound small enough that the imports below spill pages. */
  private static final int SMALL_BOUND = StorageEpochTestSupport.IMPORT_BOUND;

  @TempDir
  Path temporary;

  @AfterEach
  void restoreBound() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  /** A document large enough to spill several storage epochs under {@link #SMALL_BOUND}. */
  static String large(final CountModel model, final int items) {
    final StringBuilder document = new StringBuilder(items * 24);
    if (model == CountModel.JSON) {
      document.append('[');
      for (int i = 0; i < items; i++) {
        document.append(i == 0
            ? ""
            : ",").append("{\"i\":").append(i).append(",\"a\":[").append(i).append("]}");
      }
      return document.append(']').toString();
    }
    document.append("<big>");
    for (int i = 0; i < items; i++) {
      document.append("<o i=\"").append(i).append("\"><a>").append(i).append("</a></o>");
    }
    return document.append("</big>").toString();
  }

  private static Long2LongOpenHashMap committedCounts(final CountModel model, final ResourceSession<?, ?> session,
      final int revision) {
    try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      model.assertExact(reader, "revision " + revision);
      return model.storedCounts(reader, model.expectedCounts(reader));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Rollback part-way through an import after pages spilled
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-906")
  @DisplayName("TXN-906: rollback after a spilling import restores exact counts and the next import starts clean")
  void rollbackAfterSpilledImportRestoresCounts(final CountModel model) throws Exception {
    final Path database = model.create(temporary, CountModel.Settings.COUNTS_NONE);
    StorageEpochTestSupport.setPlainTransactionBound(SMALL_BOUND);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "[[1],{\"a\":2}]"
            : "<r><a/>t</r>");
        writer.commit();
      }
      final Long2LongOpenHashMap committed = committedCounts(model, session, 1);
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.moveToTopLevel(writer);
        model.importAsFirstChild(writer, large(model, 20_000));
        assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) > 0, "the import spilled pages before the rollback");
        writer.rollback();
        assertEquals(committed, model.storedCounts(writer, model.expectedCounts(writer)),
            "the writer's view after rollback equals the last committed revision");
        model.assertExact(writer, "writer after rollback");

        // A following import in the same writer starts clean: no running value survives the rollback.
        CountModel.moveToTopLevel(writer);
        model.importAsFirstChild(writer, large(model, 3_000));
        model.assertExact(writer, "the next import in the same writer");
        writer.commit();
      }
      assertEquals(committed, committedCounts(model, session, 1), "revision 1 is unchanged");
      committedCounts(model, session, 2);
    }
    model.assertEveryRevisionExactAfterColdReopen(database, "rollback after spill");
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-906", "TXN-904"})
  @DisplayName("TXN-906: rollback after an exhausted reservation flushed ordinary records publishes no count")
  void rollbackAfterExhaustedReservationPublishesNothing(final CountModel model) throws Exception {
    final Path database = model.create(temporary, CountModel.Settings.COUNTS_ROLLING);
    StorageEpochTestSupport.setPlainTransactionBound(SMALL_BOUND);
    CountSeam.withProperty(CountSeam.RESERVATION_PROPERTY, "1", () -> {
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        try (final NodeTrx writer = session.beginNodeTrx()) {
          model.importAsFirstChild(writer, model == CountModel.JSON
              ? "[[1]]"
              : "<r><a/></r>");
          writer.commit();
        }
        final Long2LongOpenHashMap committed = committedCounts(model, session, 1);
        try (final NodeTrx writer = session.beginNodeTrx()) {
          CountModel.moveToTopLevel(writer);
          model.importAsFirstChild(writer, nested(model, 12, 400));
          assertTrue(CountSeam.importExhaustionDepth() >= 0, "the tiny reservation was exhausted");
          writer.rollback();
        }
        assertEquals(1, session.getMostRecentRevisionNumber());
        assertEquals(committed, committedCounts(model, session, 1));
        try (final NodeTrx writer = session.beginNodeTrx()) {
          CountModel.moveToTopLevel(writer);
          model.importAsFirstChild(writer, nested(model, 12, 400));
          writer.commit();
        }
      }
    });
    model.assertEveryRevisionExactAfterColdReopen(database, "commit after exhausted reservation");
  }

  /**
   * Nested containers of {@code depth}, each holding {@code leaves} leaves before the next opening.
   */
  static String nested(final CountModel model, final int depth, final int leaves) {
    final StringBuilder document = new StringBuilder();
    for (int level = 0; level < depth; level++) {
      if (model == CountModel.JSON) {
        document.append('[');
        for (int i = 0; i < leaves; i++) {
          document.append(i).append(',');
        }
      } else {
        document.append("<n>");
        for (int i = 0; i < leaves; i++) {
          document.append("<l/>");
        }
      }
    }
    for (int level = 0; level < depth; level++) {
      document.append(model == CountModel.JSON
          ? "0]"
          : "</n>");
    }
    return document.toString();
  }

  // ---------------------------------------------------------------------------------------------
  // Revert
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-906")
  @DisplayName("TXN-906: a revert to revision k republishes k's counts, and later mutations keep them exact")
  void revertRepublishesCountsAndMutationsStayExact(final CountModel model) throws Exception {
    final Path database = model.create(temporary, CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "[[1,2],{\"a\":[3]}]"
            : "<r><a>t</a><b/></r>");
        writer.commit();
        CountModel.moveToTopLevel(writer);
        model.importAsFirstChild(writer, large(model, 200));
        writer.commit();
      }
      final Long2LongOpenHashMap first = committedCounts(model, session, 1);
      try (final NodeTrx writer = session.beginNodeTrx()) {
        writer.revertTo(1);
        writer.commit();
      }
      assertEquals(first, committedCounts(model, session, 3), "the revert republishes revision 1's counts");
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.moveToTopLevel(writer);
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "{\"after\":[1]}"
            : "<after>1</after>");
        model.assertExact(writer, "a mutation after the revert");
        writer.commit();
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, "revert");
  }

  // ---------------------------------------------------------------------------------------------
  // Crash part-way through an import after epochs spilled, and between commit phases
  // ---------------------------------------------------------------------------------------------

  /** The forked writer: commits a base revision, then imports and commits in a loop until killed. */
  public static final class CrashingWriter {
    public static void main(final String[] arguments) throws Exception {
      final CountModel model = CountModel.valueOf(arguments[0]);
      final Path database = Path.of(arguments[1]);
      final boolean tiny = Boolean.parseBoolean(arguments[2]);
      if (tiny) {
        System.setProperty(CountSeam.RESERVATION_PROPERTY, "1");
      }
      StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
      model.create(database.getParent(), CountModel.Settings.COUNTS_ROLLING);
      try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
        try (final NodeTrx writer = session.beginNodeTrx()) {
          model.importAsFirstChild(writer, model == CountModel.JSON
              ? "[]"
              : "<root/>");
          writer.commit();
        }
        System.out.println("COMMITTED " + session.getMostRecentRevisionNumber());
        for (int round = 0;; round++) {
          try (final NodeTrx writer = session.beginNodeTrx()) {
            CountModel.moveToTopLevel(writer);
            model.importAsFirstChild(writer, tiny
                ? nested(model, 10, 300)
                : large(model, 4_000));
            if (StorageEpochTestSupport.rotatedEpochs(writer) > 0) {
              System.out.println("SPILLED " + round);
            }
            System.out.flush();
            writer.commit();
            System.out.println("COMMITTED " + session.getMostRecentRevisionNumber());
            System.out.flush();
          }
        }
      }
    }
  }

  static Stream<Arguments> crashCases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final String point : new String[] {"after-spill", "random"}) {
        cases.add(Arguments.of(model, point));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("crashCases")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-906")
  @DisplayName("TXN-906: after a crash mid-import or mid-commit, the last committed revision holds exact counts")
  void crashLeavesTheLastCommittedRevisionExact(final CountModel model, final String point) throws Exception {
    crash(model, point, false);
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("crashCases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-906", "TXN-904"})
  @DisplayName("TXN-906: a crash after an exhausted reservation flushed ordinary records exposes no unpublished count")
  void crashAfterExhaustedReservationLeavesTheLastCommittedRevisionExact(final CountModel model, final String point)
      throws Exception {
    crash(model, point, true);
  }

  private void crash(final CountModel model, final String point, final boolean tiny) throws Exception {
    assumeTrue("true".equals(System.getProperty("sirix.crash.run")),
        "opt-in via -Dsirix.crash.run=true (forks and SIGKILLs a writer JVM)");
    final Path directory = Files.createDirectories(temporary.resolve(model + "-" + point + "-" + tiny));
    final Path database = directory.resolve(model.name().toLowerCase() + "-db");
    final String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    final Process writer = new ProcessBuilder(java, "-Xmx1g", "--enable-preview", "--enable-native-access=ALL-UNNAMED",
        "--add-modules", "jdk.incubator.vector", "-Dsirix.allocator.maxSize=256M", "-Djava.io.tmpdir=" + directory,
        CountSeam.DIAG_ARGUMENT, "-cp", System.getProperty("java.class.path"), CrashingWriter.class.getName(),
        model.name(), database.toString(), Boolean.toString(tiny))
                                                                  .redirectError(
                                                                      directory.resolve("writer.log").toFile())
                                                                  .start();
    int lastAcknowledged = 0;
    try (final BufferedReader out =
        new BufferedReader(new InputStreamReader(writer.getInputStream(), StandardCharsets.UTF_8))) {
      final long killAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1500 + (long) (Math.random() * 1500));
      String line;
      while ((line = out.readLine()) != null) {
        if (line.startsWith("COMMITTED ")) {
          lastAcknowledged = Integer.parseInt(line.substring("COMMITTED ".length()));
        }
        final boolean kill = point.equals("after-spill")
            ? line.startsWith("SPILLED ") && lastAcknowledged >= 2
            : lastAcknowledged >= 2 && System.nanoTime() >= killAt;
        if (kill) {
          writer.destroyForcibly();
          break;
        }
      }
    }
    assertTrue(writer.waitFor(120, TimeUnit.SECONDS), "the writer died");
    assertTrue(lastAcknowledged >= 1, "the writer committed its base revision");

    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      // Opening a writer runs the existing recovery protocol; no count-specific mechanism is involved.
      try (final NodeTrx recovery = session.beginNodeTrx()) {
        model.assertExact(recovery, "writer after recovery");
        recovery.rollback();
      }
      final int head = session.getMostRecentRevisionNumber();
      assertTrue(head >= lastAcknowledged, "every acknowledged commit is durable");
      for (int revision = 1; revision <= head; revision++) {
        committedCounts(model, session, revision);
        try (final var paths = session.openPathSummary(revision)) {
          CountOracle.assertPathSummaryExact(paths, "path summary of revision " + revision + " after the crash");
        }
      }
      try (final NodeTrx writer2 = session.beginNodeTrx()) {
        CountModel.moveToTopLevel(writer2);
        model.importAsFirstChild(writer2, large(model, 100));
        writer2.commit();
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, "after crash recovery and a further commit");
  }
}
