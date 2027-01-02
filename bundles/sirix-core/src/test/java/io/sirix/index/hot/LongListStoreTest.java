/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.hot.LongListStore.Plan;
import io.sirix.index.hot.LongListStore.Seen;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-290: nothing is lost. After every commit of a random history, and after every truncation, all
 * revisions are read with empty caches through the PATH, CAS, NAME and VALIDTIME index and compared
 * with a model outside the store.
 *
 * <p>
 * {@code -Dsirix.lists.histories=N} runs N histories for each versioning type and window,
 * {@code -Dsirix.lists.seed} is the first seed.
 */
@Verifies("FMT-290")
@Isolated
@ExtendWith(ExhaustiveStructuralChecks.class)
@DisplayName("Long posting lists of a document")
final class LongListStoreTest {

  private static final int HISTORIES = Integer.getInteger("sirix.lists.histories", 1);
  private static final long SEED = Long.getLong("sirix.lists.seed", 1);
  private static final int STEPS = Integer.getInteger("sirix.lists.steps", 9);

  @TempDir
  Path directory;

  /** Pages are joined every 16 inserts instead of after thousands. */
  @BeforeEach
  void joinSoon() {
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(16);
  }

  @AfterEach
  void clearCaches() {
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8}) {
        stores.add(Arguments.of(versioning, window));
      }
    }
    return stores.stream();
  }

  @ParameterizedTest(name = "{0}, {1} revisions to restore")
  @MethodSource("stores")
  @DisplayName("every revision after every commit")
  void everyRevisionAfterEveryCommit(final VersioningType versioning, final int window) {
    for (int history = 0; history < HISTORIES; history++) {
      final long seed = SEED + 100L * history + 10L * versioning.ordinal() + window;
      // Every second store has its records on both sides of the end of a chunk of 65,536 keys.
      final int filler = (seed & 1) == 0
          ? 0
          : 64_500;
      final Path location = directory.resolve("store-" + history);
      final LongListStore store =
          new LongListStore(new Plan(versioning, window, seed, 900 + (int) (seed % 4) * 300, filler), location);
      store.create();
      long compared = store.everyRevision(location, store.newestRevision(), "create", false);
      for (int step = 0; step < STEPS; step++) {
        final String what = store.step();
        compared += store.everyRevision(location, store.newestRevision(), "step " + step + ": " + what, false);
      }
      final Seen seen = store.seen();
      System.out.printf("LONG-LISTS %s window %d seed %d: %d revisions, %d keys compared, %s%n", versioning, window, seed,
          store.newestRevision(), compared, seen);
      assertTrue(
          seen.grownLong() > 0 && seen.shrunkShort() > 0 && seen.insertedAgain() > 0 && seen.splits() > 0
              && seen.reverts() > 0 && seen.truncations() > 0 && seen.rollbacks() > 0 && seen.overlapping() > 0,
          () -> "the history has every case: " + seen);
      Databases.clearGlobalCaches();
      Databases.removeDatabase(location);
    }
  }
}
