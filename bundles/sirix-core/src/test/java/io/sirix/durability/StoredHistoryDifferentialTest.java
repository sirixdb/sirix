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
 * No loss and no wrong answer over a random history: after every commit, revert, truncate or
 * rollback the store is opened again with empty caches and every revision is read completely,
 * through the cursor and through each declared index, and compared with a model outside the store.
 *
 * <p>
 * The default suite runs one short history for each versioning type and each restore window of 1,
 * 2, 3 and 8. {@code -Dsirix.history.count=N} runs N histories for each of the 16, with
 * {@code -Dsirix.history.steps}, {@code -Dsirix.history.records} and {@code -Dsirix.history.seed}
 * (the first seed) as wanted. A failure prints the plan that repeats it.
 */
final class StoredHistoryDifferentialTest {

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
  @Verifies("VER-207")
  @Verifies("VER-301")
  @Verifies("VER-307")
  @Verifies("TXN-204")
  void everyRevisionIsWholeAfterEveryCommit(final VersioningType versioning, final int window) {
    long compared = 0;
    int written = 0;
    for (int i = 0; i < COUNT; i++) {
      final Plan plan = new Plan(versioning, window, SEED + i, RECORDS, i % 4 == 3
          ? 70_000
          : 3_000);
      final Path location = directory.resolve("history-" + i);
      final StoredHistory history = new StoredHistory(plan, location);
      try {
        history.create();
        compared += StoredHistoryCheck.everyRevision(history, location, history.newestRevision(), "after the load");
        written++;
        for (int step = 1; step <= STEPS; step++) {
          Databases.clearGlobalCaches();
          final String what = history.step();
          written++;
          compared += StoredHistoryCheck.everyRevision(history, location, history.newestRevision(),
              "step " + step + ": " + what);
        }
      } catch (final RuntimeException e) {
        throw new AssertionError(plan + ": the store failed", e);
      }
      Databases.clearGlobalCaches();
      Databases.removeDatabase(location);
    }
    System.out.printf("%s, window %d: %d histories from seed %d, %d revisions written, %d answers compared%n",
        versioning, window, COUNT, SEED, written, compared);
  }
}
