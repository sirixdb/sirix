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
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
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
  private static final int DAMAGES = Integer.getInteger("sirix.lists.damages", 120);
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

  /**
   * One bit of the stored pages is changed, in a leaf page or anywhere in the file. A read through the
   * indexes is refused, or the answers are those of the model because nothing read that byte.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("a changed bit in the file never gives other keys")
  void aChangedBitInTheFileNeverGivesOtherKeys(final VersioningType versioning) throws IOException {
    final Path location = directory.resolve("damaged");
    final LongListStore store = new LongListStore(new Plan(versioning, 3, 5, 300, 0), location);
    store.create();
    for (int step = 0; step < 4; step++) {
      store.step();
    }
    final List<Long> leaves = List.copyOf(store.leafPagesInFile());
    final Path file = store.dataFile();
    final byte[] bytes = Files.readAllBytes(file);
    final SplittableRandom random = new SplittableRandom(versioning.ordinal());
    int refused = 0;
    for (int damage = 0; damage < DAMAGES; damage++) {
      // Three of four in the first bytes of a leaf page, whose length is not known here.
      final int at = damage % 4 == 0
          ? random.nextInt(bytes.length)
          : (int) Math.min(bytes.length - 1, leaves.get(random.nextInt(leaves.size())) + random.nextInt(400));
      final byte[] damaged = bytes.clone();
      damaged[at] ^= (byte) (1 << random.nextInt(8));
      Files.write(file, damaged);
      try {
        store.everyRevision(location, store.newestRevision(), "bit changed in byte " + at, false);
      } catch (final RuntimeException refusal) {
        refused++;
      } finally {
        Databases.clearGlobalCaches();
        Files.write(file, bytes);
      }
    }
    store.everyRevision(location, store.newestRevision(), "the file as it was", false);
    System.out.printf("LONG-LISTS %s: %d of %d changed bits refused, %d leaf pages%n", versioning, refused, DAMAGES,
        leaves.size());
    assertTrue(refused > DAMAGES / 2, refused + " of " + DAMAGES + " were refused");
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
