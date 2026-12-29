package io.sirix.durability;

import io.sirix.access.Databases;
import io.sirix.durability.StoredHistory.Plan;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * The counterpart of {@link StoredHistoryDifferentialTest} for XML: elements, attributes, text,
 * comments and processing instructions of a random history, read back completely from every
 * revision after every commit, through the cursor and the NAME, PATH and CAS indexes.
 */
final class StoredXmlHistoryTest {

  private static final int COUNT = Integer.getInteger("sirix.history.count", 1);
  private static final int STEPS = Integer.getInteger("sirix.history.steps", 9);
  private static final int RECORDS = Integer.getInteger("sirix.history.records", 40);
  private static final long SEED = Long.getLong("sirix.history.seed", 1);

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8}) {
        stores.add(Arguments.of(versioning, window));
      }
    }
    return stores.stream();
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "{0}, window {1}")
  @MethodSource("stores")
  @Verifies("VER-101")
  @Verifies("VER-301")
  @Verifies("VER-307")
  @Verifies("TXN-204")
  void everyRevisionIsWholeAfterEveryCommit(final VersioningType versioning, final int window) {
    int written = 0;
    long compared = 0;
    for (int i = 0; i < COUNT; i++) {
      final Plan plan = new Plan(versioning, window, SEED + i, RECORDS, i % 4 == 3
          ? 70_000
          : 3_000);
      final Path location = directory.resolve("history-" + i);
      final StoredXmlHistory history = new StoredXmlHistory(plan, location);
      try {
        history.create();
        compared += history.everyRevision("after the load", false);
        for (int step = 1; step <= STEPS; step++) {
          Databases.clearGlobalCaches();
          final String what = history.step();
          compared += history.everyRevision("step " + step + ": " + what, false);
        }
      } catch (final RuntimeException e) {
        throw new AssertionError(plan + ": the store failed", e);
      }
      written += history.newestRevision();
      Databases.clearGlobalCaches();
      Databases.removeDatabase(location);
    }
    System.out.printf(
        "XML, %s, window %d: %d histories from seed %d, %d revisions at their ends, %d answers compared%n", versioning,
        window, COUNT, SEED, written, compared);
  }
}
