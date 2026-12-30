package io.sirix.backup;

import io.sirix.access.Databases;
import io.sirix.backup.BackupManager.BackupSummary;
import io.sirix.backup.BackupManager.ResourceSummary;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-614 for everything a store can hold: a database is backed up while another thread commits to
 * it, restored into an empty place, and every revision of every resource is compared with a model
 * of what was written, through the cursor and through every index. The comparison covers what lies
 * beneath the value page (symbol tables and dictionaries), the checksums of every fragment that is
 * read, the change log, the valid-time index and the temporal aggregates of the derived resource.
 *
 * <p>
 * {@code -Dsirix.history.seed} takes another history.
 */
@Verifies("TXN-614")
@Timeout(300)
final class BackupOfHistoriesTest {

  private static final long SEED = Long.getLong("sirix.history.seed", 1);

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (final BackupTestStore.Model model : BackupTestStore.Model.values()) {
      for (final VersioningType versioning : VersioningType.values()) {
        stores.add(Arguments.of(model, versioning));
      }
    }
    return stores.stream();
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("stores")
  @DisplayName("TXN-614: a backup taken while commits run restores every revision of every resource")
  void aBackupUnderCommitsHoldsEveryRevision(final BackupTestStore.Model model, final VersioningType versioning)
      throws ExecutionException, InterruptedException {
    final BackedUpHistories store =
        BackedUpHistories.create(model, versioning, SEED, directory.resolve("source"), 7);
    final Map<String, Integer> atStart = store.heads();
    final Path backup = directory.resolve("backup");
    final BackupSummary summary;
    final Semaphore committed = new Semaphore(0);
    final AtomicBoolean ended = new AtomicBoolean();
    try (final ExecutorService executor = Executors.newSingleThreadExecutor()) {
      final List<Future<?>> writer = new ArrayList<>();
      final BackupProgress underCommits = new BackupProgress() {
        @Override
        public void started() {
          writer.add(executor.submit(() -> {
            try {
              while (!ended.get()) {
                store.step();
                committed.release();
              }
            } finally {
              // A writer that failed must not leave the backup waiting; its failure is reported below.
              committed.release(Integer.MAX_VALUE / 2);
            }
          }));
          committed.acquireUninterruptibly();
        }

        /** Every resource is copied after at least one more commit to it. */
        @Override
        public void copying(final String resourceName) {
          committed.drainPermits();
          committed.acquireUninterruptibly();
        }
      };
      try {
        summary = BackupManager.backupDatabase(store.location(), backup, underCommits);
      } finally {
        ended.set(true);
      }
      writer.getFirst().get();
    }
    assertEquals(atStart, heads(summary));

    final Path restored = directory.resolve("restored");
    Databases.clearGlobalCaches();
    assertEquals(atStart, heads(BackupManager.restoreDatabase(backup, restored)));
    final BackedUpHistories copy = store.copiedTo(restored, atStart);
    long compared = copy.everyRevision("restored", false);
    compared += store.everyRevision("the original after the backup", false);

    // The copy is a database of its own: it goes on from the restored head, the original stays.
    copy.step();
    copy.step();
    compared += copy.everyRevision("continued after the restore", false);
    compared += store.everyRevision("the original after commits to the copy", false);
    System.out.printf("%s, %s: seed %d, heads %s backed up under commits to %s, %d truncations refused,"
        + " %d answers compared%n", model, versioning, SEED, atStart, store.heads(), store.refusedTruncations(),
        compared);
  }

  static Map<String, Integer> heads(final BackupSummary summary) {
    final Map<String, Integer> heads = new TreeMap<>();
    for (final ResourceSummary resource : summary.resources()) {
      heads.put(resource.resourceName(), resource.mostRecentRevision());
    }
    return heads;
  }
}
