package io.sirix.backup;

import io.sirix.access.Databases;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * TXN-614 clauses 6 and 7: the process is killed during a backup and during a restore, at every
 * step and while files are copied.
 *
 * <ol>
 * <li>The original keeps every revision whose commit returned, and the backup and its restore stay
 * as they were.</li>
 * <li>What the killed process left is refused, or it is the whole database: never a part of it.</li>
 * <li>A backup or restore into another place succeeds afterwards.</li>
 * </ol>
 */
@Verifies("TXN-614")
@Timeout(300)
final class KilledBackupTest {

  private static final long SEED = Long.getLong("sirix.history.seed", 1);
  /** Bytes beside the histories, so that a kill can meet a running copy. */
  private static final int BALLAST = 24 << 20;
  private static final String NONE = "-";

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> stores() {
    return BackupOfHistoriesTest.stores();
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("stores")
  @DisplayName("TXN-614: a killed backup leaves the original whole and nothing that passes for a backup")
  void aKilledBackup(final BackupTestStore.Model model, final VersioningType versioning) throws Exception {
    final BackedUpHistories store = store(model, versioning);
    final SplittableRandom random = new SplittableRandom(SEED);
    final List<String> steps = List.of("copying values", "copying plain", "completing", NONE, NONE);
    for (int kill = 0; kill < steps.size(); kill++) {
      final String step = steps.get(kill);
      final Path target = directory.resolve("killed-" + kill);
      final Map<String, Integer> atStart = store.heads();
      final List<String> log = kill("backup", store.location(), target, step, random.nextDouble());

      // Every commit that returned is there; the one that ran when the process died may be.
      replay(store, log);
      store.everyRevision("the original after kill " + kill + " at " + step, true);
      final @Nullable Path left = wholeOrRefused(target, step, log);
      if (left != null) {
        store.copiedTo(left, atStart).everyRevision("restored from what kill " + kill + " left", true);
      }
    }

    // Nothing of the killed backups hinders the next one.
    final Path backup = directory.resolve("backup");
    assertEquals(store.heads(), histories(BackupManager.backupDatabase(store.location(), backup)));
    final Path restored = directory.resolve("restored");
    BackupManager.restoreDatabase(backup, restored);
    store.copiedTo(restored, store.heads()).everyRevision("restored from the backup after the kills", true);
  }

  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("stores")
  @DisplayName("TXN-614: a killed restore leaves the backup as it was and nothing that passes for a database")
  void aKilledRestore(final BackupTestStore.Model model, final VersioningType versioning) throws Exception {
    final BackedUpHistories store = store(model, versioning);
    final Path backup = directory.resolve("backup");
    BackupManager.backupDatabase(store.location(), backup);
    final Map<String, Integer> files = BackupTestStore.fileState(backup);
    final SplittableRandom random = new SplittableRandom(SEED);
    final List<String> steps = List.of("completing", NONE, NONE);
    for (int kill = 0; kill < steps.size(); kill++) {
      final String step = steps.get(kill);
      final Path target = directory.resolve("killed-" + kill);
      final List<String> log = kill("restore", backup, target, step, random.nextDouble());
      assertEquals(files, BackupTestStore.fileState(backup), "a restore only reads the backup");
      final @Nullable Path left = wholeOrRefused(target, step, log);
      if (left != null) {
        store.copiedTo(left, store.heads()).everyRevision("restored again from what kill " + kill + " left", true);
      }
    }
    final Path restored = directory.resolve("restored");
    BackupManager.restoreDatabase(backup, restored);
    store.copiedTo(restored, store.heads()).everyRevision("restored after the kills", true);
  }

  /** Copying the settings is the last thing a restore does before the target is a database. */
  @ParameterizedTest
  @EnumSource(BackupTestStore.Model.class)
  @DisplayName("TXN-614: a target whose settings are written in part does not pass for a database")
  void aPartOfTheSettingsIsRefused(final BackupTestStore.Model model) throws IOException {
    final Path source = directory.resolve("source");
    try (final BackupTestStore store = new BackupTestStore(model, source)) {
      store.create("one");
      store.commit("one", "1");
    }
    final Path backup = directory.resolve("backup");
    BackupManager.backupDatabase(source, backup);
    final Path settings = backup.resolve("dbsetting.obj");
    final byte[] whole = Files.readAllBytes(settings);
    for (final int length : new int[] {0, 1, whole.length / 2, whole.length - 1}) {
      Files.write(settings, Arrays.copyOf(whole, length));
      Databases.clearGlobalCaches();
      final Path target = directory.resolve("from-" + length);
      assertThrows(SirixIOException.class, () -> BackupManager.restoreDatabase(backup, target),
          () -> length + " of " + whole.length + " bytes");
      assertFalse(Files.exists(target), "a refused restore makes nothing");
      assertThrows(SirixIOException.class, () -> Databases.openJsonDatabase(backup));
      assertThrows(SirixIOException.class, () -> Databases.openXmlDatabase(backup));
    }
    Files.write(settings, whole);
    assertEquals(1, BackupManager.restoreDatabase(backup, directory.resolve("whole")).resources().size());
  }

  private BackedUpHistories store(final BackupTestStore.Model model, final VersioningType versioning)
      throws IOException {
    final BackedUpHistories store = BackedUpHistories.create(model, versioning, SEED, directory.resolve("source"), 4);
    // A backup copies a resource directory whole, so a file in it gives the copy something to do.
    final byte[] bytes = new byte[BALLAST];
    new SplittableRandom(SEED).nextBytes(bytes);
    Files.write(store.location().resolve("resources").resolve("values").resolve("indexes").resolve("ballast"), bytes);
    return store;
  }

  /**
   * Runs {@link KilledBackupMain} and kills it at {@code step}, or once {@code share} of the source's
   * bytes are in the target.
   *
   * @return the lines of its log
   */
  private List<String> kill(final String operation, final Path source, final Path target, final String step,
      final double share) throws IOException, InterruptedException {
    final Path log = Files.createTempFile(directory, "log", ".txt");
    final Path output = Files.createTempFile(directory, "output", ".txt");
    final long enough = (long) (share * size(source));
    final Process process =
        new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx512m",
            "--enable-native-access=ALL-UNNAMED", "--add-modules", "jdk.incubator.vector", "--add-opens",
            "java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens", "java.base/java.nio=ALL-UNNAMED", "-cp",
            System.getProperty("java.class.path"), KilledBackupMain.class.getName(), operation, source.toString(),
            target.toString(), log.toString(), step).redirectErrorStream(true)
                                                    .redirectOutput(output.toFile())
                                                    .start();
    try {
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      while (!(step.equals(NONE)
          ? size(target) > enough
          : Files.readString(log).contains("at step"))) {
        if (!process.isAlive()) {
          fail("the process ended by itself:\n" + Files.readString(output));
        }
        assertTrue(System.nanoTime() < deadline, () -> "the process did not reach " + step);
        TimeUnit.MICROSECONDS.sleep(200);
      }
    } finally {
      process.destroyForcibly(); // SIGKILL on Linux: no hook runs and nothing is flushed.
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the killed process ended");
    }
    final String text = Files.readString(log);
    return text.substring(0, text.lastIndexOf('\n') + 1).lines().toList();
  }

  /** Brings the models to what the killed process committed. */
  private static void replay(final BackedUpHistories store, final List<String> log) {
    final Map<String, Integer> before = store.heads();
    int commits = 0;
    for (final String line : log) {
      final int space = line.indexOf(' ');
      if (space > 0 && before.containsKey(line.substring(0, space))) {
        store.revertedElsewhere(line.substring(0, space), Integer.parseInt(line.substring(space + 1)));
        commits++;
      }
    }
    assertTrue(commits > 0, "commits ran during the backup");
    for (final Map.Entry<String, Integer> acknowledged : store.heads().entrySet()) {
      final String resource = acknowledged.getKey();
      final int recovered = store.recoveredRevision(resource);
      assertTrue(recovered == acknowledged.getValue() || recovered == acknowledged.getValue() + 1,
          () -> resource + " is at " + recovered + " after commits up to " + acknowledged.getValue());
      if (recovered > acknowledged.getValue()) {
        // The commit was durable before its line was. The process reverts to the next older revision
        // in each round, and a resource takes part in every round.
        store.revertedElsewhere(resource, 1 + (acknowledged.getValue() - before.get(resource)));
      }
    }
  }

  /**
   * Restores what a killed process left at {@code target}, or proves that it is refused.
   *
   * @return the restored copy, or null if it was refused
   */
  private @Nullable Path wholeOrRefused(final Path target, final String step, final List<String> log) {
    final Path again = directory.resolve("again-" + target.getFileName());
    if (step.equals(NONE)) {
      try {
        BackupManager.restoreDatabase(target, again);
        return again;
      } catch (final SirixUsageException refused) {
        assertFalse(log.contains("done"), () -> "a finished target is refused: " + refused);
      }
    }
    assertThrows(SirixUsageException.class, () -> BackupManager.restoreDatabase(target, again));
    assertFalse(Files.exists(again), "a refused restore makes nothing");
    assertThrows(SirixUsageException.class, () -> BackupManager.restoreDatabase(target, target.resolve("inside")));
    return null;
  }

  private static Map<String, Integer> histories(final BackupManager.BackupSummary summary) {
    return BackupOfHistoriesTest.heads(summary);
  }

  /** The bytes below {@code directory}, whose files another process creates and deletes meanwhile. */
  private static long size(final Path directory) throws IOException {
    if (!Files.isDirectory(directory)) {
      return 0;
    }
    long size = 0;
    final List<Path> open = new ArrayList<>(List.of(directory));
    while (!open.isEmpty()) {
      try (final Stream<Path> entries = Files.list(open.removeLast())) {
        for (final Path entry : (Iterable<Path>) entries::iterator) {
          if (Files.isDirectory(entry)) {
            open.add(entry);
          } else {
            size += sizeOf(entry);
          }
        }
      }
    }
    return size;
  }

  private static long sizeOf(final Path file) throws IOException {
    try {
      return Files.size(file);
    } catch (final NoSuchFileException gone) {
      return 0;
    }
  }
}
