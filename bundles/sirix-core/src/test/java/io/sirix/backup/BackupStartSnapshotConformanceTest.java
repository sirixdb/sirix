package io.sirix.backup;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.BackupPins;
import io.sirix.access.Databases;
import io.sirix.access.DatabasesInternals;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.backup.BackupManager.BackupSummary;
import io.sirix.backup.BackupManager.ResourceSummary;
import io.sirix.backup.BackupTestStore.Model;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.exception.SirixThreadedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.io.IOStorage;
import io.sirix.spec.Verifies;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TXN-614: a backup copies exactly the resources and revisions that were current when it started,
 * and dropping one of them while it runs fails at once. Every concurrent step is placed through
 * {@link BackupProgress}, so no test depends on timing.
 */
@Verifies("TXN-614")
@Timeout(120)
final class BackupStartSnapshotConformanceTest {

  private static final String IN_PROGRESS = "backup in progress";

  @TempDir
  Path tempDir;

  private BackupTestStore twoResources(final Model model) {
    final BackupTestStore store = new BackupTestStore(model, tempDir.resolve("source-db"));
    for (final String name : List.of("one", "two")) {
      store.create(name);
      for (int revision = 1; revision <= 3; revision++) {
        store.commit(name, name + "-" + revision);
      }
    }
    return store;
  }

  private Path backupDir() {
    return tempDir.resolve("backup");
  }

  private static Map<String, Integer> manifest(final List<ResourceSummary> resources) {
    final Map<String, Integer> manifest = new TreeMap<>();
    for (final ResourceSummary resource : resources) {
      manifest.put(resource.resourceName(), resource.mostRecentRevision());
    }
    return manifest;
  }

  private static void assertInProgress(final Exception refusal, final String name) {
    assertTrue(refusal.getMessage().contains(IN_PROGRESS), refusal::getMessage);
    assertTrue(refusal.getMessage().contains(name), refusal::getMessage);
  }

  private static BackupProgress onStart(final Runnable action) {
    return new BackupProgress() {
      @Override
      public void started() {
        action.run();
      }
    };
  }

  private static BackupProgress onFirstCopy(final Runnable action) {
    final AtomicBoolean done = new AtomicBoolean();
    return new BackupProgress() {
      @Override
      public void copying(final String resourceName) {
        if (done.compareAndSet(false, true)) {
          action.run();
        }
      }
    };
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  @DisplayName("TXN-614: commits and creates after the start stay out of the backup")
  void backupHoldsExactlyTheResourcesAndRevisionsOfItsStart(final Model model) {
    try (final BackupTestStore store = twoResources(model)) {
      final Map<String, List<String>> atStart = store.contents();
      final Map<String, Set<String>> filesAtStart =
          Map.of("one", filePaths(store.resourcePath("one")), "two", filePaths(store.resourcePath("two")));
      final BackupSummary summary = BackupManager.backupDatabase(store.path(), backupDir(), new BackupProgress() {
        @Override
        public void started() {
          store.commit("one", "after the start");
          store.commit("two", "after the start");
          assertTrue(store.create("later"));
          store.commit("later", "after the start");
        }

        @Override
        public void copying(final String resourceName) {
          store.commit("one", "while copying " + resourceName);
          store.commit("two", "while copying " + resourceName);
        }
      });

      assertEquals(Map.of("one", 3, "two", 3), manifest(summary.resources()));
      assertEquals(Set.of("one", "two"), entryNames(backupDir().resolve("resources")));
      for (final String name : List.of("one", "two")) {
        assertEquals(model == Model.JSON, hasFileOfALaterRevision(store.resourcePath(name), 3),
            "test setup: the JSON source has later update-diff sidecars");
        assertEquals(filesAtStart.get(name), filePaths(backupDir().resolve("resources").resolve(name)));
        assertEquals(6, store.history(name).size(), "the source keeps every commit");
      }
      for (final ResourceSummary resource : summary.resources()) {
        assertEquals(sizeOf(backupDir().resolve("resources").resolve(resource.resourceName())), resource.bytesCopied());
      }
      assertEquals(sizeOf(backupDir()), summary.totalBytesCopied());
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  @Test
  @DisplayName("TXN-614: runtime files are left out, and every other file of a resource is copied")
  void onlyRuntimeFilesAreLeftOut() throws IOException {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final Path resource = store.resourcePath("one");
      Files.createDirectories(resource.resolve("projection-sort-spill"));
      final Set<String> expected = new TreeSet<>(filePaths(resource));
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        for (final String runtimeFile : List.of("projection-sort-spill/run-1", "data/sirix.spill", "log/marker",
            "update-operations/diff.json.tmp1")) {
          writeFile(resource.resolve(runtimeFile));
        }
        for (final String unknownFile : List.of("indexes/notes.txt", "data/notes.txt", "notes.txt")) {
          writeFile(resource.resolve(unknownFile));
          expected.add(unknownFile);
        }
      }));
      assertEquals(expected, filePaths(backupDir().resolve("resources").resolve("one")));
    }
  }

  private static void writeFile(final Path file) {
    try {
      Files.writeString(file, "content");
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  @DisplayName("TXN-614: a restored database, whose files end at the pinned revision, can be backed up again")
  void aRestoredDatabaseCanBeBackedUp(final Model model) {
    final Path restored = tempDir.resolve("restored");
    final Path secondBackup = tempDir.resolve("second");
    try (final BackupTestStore store = twoResources(model)) {
      final Map<String, List<String>> contents = store.contents();
      BackupManager.backupDatabase(store.path(), backupDir());
      BackupManager.restoreDatabase(backupDir(), restored);
      BackupManager.backupDatabase(restored, secondBackup);
      assertEquals(contents, store.restoredContents(secondBackup, tempDir.resolve("restored-again")));
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  @DisplayName("TXN-614: backup and restore carry the key selector of the database and count every byte")
  void theKeySelectorIsCopiedAndEveryByteCounted(final Model model) throws IOException {
    final Path keys = Path.of("keyselector", "keys.bin");
    final byte[] content = {4, 8, 15, 16, 23, 42};
    final Path restored = tempDir.resolve("restored");
    try (final BackupTestStore store = twoResources(model)) {
      Files.createDirectories(store.path().resolve(keys).getParent());
      Files.write(store.path().resolve(keys), content);

      final BackupSummary backup = BackupManager.backupDatabase(store.path(), backupDir());
      assertArrayEquals(content, Files.readAllBytes(backupDir().resolve(keys)));
      assertEquals(sizeOf(backupDir()), backup.totalBytesCopied());

      final BackupSummary restore = BackupManager.restoreDatabase(backupDir(), restored);
      assertArrayEquals(content, Files.readAllBytes(restored.resolve(keys)));
      assertEquals(sizeOf(backupDir()), restore.totalBytesCopied());
    }
  }

  private static Set<String> filePaths(final Path directory) {
    return BackupTestStore.fileState(directory).keySet();
  }

  private static long sizeOf(final Path directory) {
    return filePaths(directory).stream().mapToLong(file -> directory.resolve(file).toFile().length()).sum();
  }

  private static Set<String> entryNames(final Path directory) {
    try (final Stream<Path> entries = Files.list(directory)) {
      return Set.copyOf(entries.map(entry -> entry.getFileName().toString()).toList());
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  /** Whether an index catalogue or update-diff sidecar of a revision after {@code head} exists. */
  private static boolean hasFileOfALaterRevision(final Path resource, final int head) {
    final Pattern later = Pattern.compile("(?:.*toRev)?([0-9]+)(?:-enriched)?\\.(?:xml|json)");
    return Stream.concat(entryNames(resource.resolve("indexes")).stream(),
        entryNames(resource.resolve("update-operations")).stream()).anyMatch(name -> {
          final Matcher matcher = later.matcher(name);
          return matcher.matches() && Integer.parseInt(matcher.group(1)) > head;
        });
  }

  @Test
  @DisplayName("TXN-614: a resource created and a commit made before the start instant are in the backup")
  void theStartIsTheLastListingThatAddsNothing() {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final AtomicBoolean first = new AtomicBoolean(true);
      final BackupSummary summary = BackupManager.backupDatabase(store.path(), backupDir(), new BackupProgress() {
        @Override
        public void selected() {
          if (first.getAndSet(false)) {
            store.commit("one", "before the start");
            store.create("joined");
            store.commit("joined", "before the start");
            // Selected but not yet started: the drop is refused all the same.
            assertInProgress(assertThrows(IllegalStateException.class, () -> store.drop("two")), "two");
          }
        }
      });
      assertEquals(Map.of("one", 4, "two", 3, "joined", 1), manifest(summary.resources()));
      assertEquals(store.contents(), store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  @DisplayName("TXN-614: a drop during a backup is refused and changes nothing")
  void aRefusedDropChangesNothing(final Model model) {
    try (final BackupTestStore store = twoResources(model)) {
      final Map<String, List<String>> atStart = store.contents();
      final AtomicInteger refusals = new AtomicInteger();
      final Runnable dropBoth = () -> {
        final Map<String, Integer> files = BackupTestStore.fileState(store.path());
        for (final String name : List.of("one", "two")) {
          final long id = store.database().getResourceID(name);
          assertInProgress(assertThrows(IllegalStateException.class, () -> store.drop(name)), name);
          assertEquals(id, store.database().getResourceID(name));
          refusals.incrementAndGet();
        }
        assertEquals(files, BackupTestStore.fileState(store.path()));
        assertEquals(atStart, store.contents());
      };
      BackupManager.backupDatabase(store.path(), backupDir(), new BackupProgress() {
        @Override
        public void started() {
          dropBoth.run();
        }

        @Override
        public void copying(final String resourceName) {
          dropBoth.run();
        }
      });
      assertEquals(6, refusals.get(), "refused before, during and after each resource's own copy");
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));

      store.drop("one");
      assertEquals(Set.of("two"), store.contents().keySet(), "the finished backup released its pins");
    }
  }

  @Test
  @DisplayName("TXN-614: replacing a pinned resource is a drop, and a refused drop never waits")
  void replacementIsRefusedAndADropDoesNotWaitForAnotherOperation() {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService other = Executors.newSingleThreadExecutor();
        // Holds the mutation gate of "one": a drop that waited for it could not return before this closes.
        final ResourceReplacement begunBefore = store.database().beginResourceReplacement("one")) {
      final Map<String, List<String>> atStart = store.contents();
      store.create(begunBefore.stagedResourceName());
      store.commit(begunBefore.stagedResourceName(), "replacement");
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        final Future<IllegalStateException> drop =
            other.submit(() -> assertThrows(IllegalStateException.class, () -> store.drop("one")));
        assertInProgress(assertDoesNotThrow(() -> drop.get(30, TimeUnit.SECONDS)), "one");
        final Future<IllegalStateException> removal =
            other.submit(() -> assertThrows(IllegalStateException.class, () -> Databases.removeDatabase(store.path())));
        assertInProgress(assertDoesNotThrow(() -> removal.get(30, TimeUnit.SECONDS)), "source-db");
        assertInProgress(assertThrows(SirixUsageException.class, begunBefore::publish), "one");
        assertInProgress(
            assertThrows(SirixUsageException.class, () -> store.database().beginResourceReplacement("two")), "two");
        assertEquals(atStart, store.contents());
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
      begunBefore.publish();
      assertEquals(1, store.history("one").size(), "the replacement publishes once the backup has finished");
    }
  }

  @Test
  @DisplayName("TXN-614: removing the database of a running backup is refused and keeps it open")
  void removingTheDatabaseIsRefused() {
    final BackupTestStore store = twoResources(Model.JSON);
    try (store) {
      final Map<String, List<String>> atStart = store.contents();
      BackupManager.backupDatabase(store.path(), backupDir(), onFirstCopy(() -> {
        final Map<String, Integer> files = BackupTestStore.fileState(store.path());
        final IllegalStateException refusal =
            assertThrows(IllegalStateException.class, () -> Databases.removeDatabase(store.path()));
        assertInProgress(refusal, store.path().getFileName().toString());
        assertEquals(files, BackupTestStore.fileState(store.path()));
        assertEquals(atStart, store.contents(), "the open handles stay usable");
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
    Databases.removeDatabase(store.path());
    assertFalse(Files.exists(store.path()), "the finished backup released its pins");
  }

  @Test
  @DisplayName("TXN-614, TXN-615: IN_MEMORY and later resources are not pinned")
  void resourcesOutsideTheSnapshotCanBeDropped() {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      store.create("ram", StorageType.IN_MEMORY);
      store.commit("ram", "volatile");
      final BackupSummary summary = BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        store.drop("ram");
        store.create("later");
        store.drop("later");
        assertEquals(Set.of("one", "two"), store.contents().keySet());
      }));
      assertEquals(List.of("ram"), summary.notBackedUp());
      assertEquals(Map.of("one", 3, "two", 3), manifest(summary.resources()));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisplayName("TXN-614: two overlapping backups each release only their own pins")
  void overlappingBackupsReleaseOnlyTheirOwnPins(final boolean firstFinishesFirst) throws Exception {
    final Path secondBackup = tempDir.resolve("second");
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService threads = Executors.newFixedThreadPool(2)) {
      final Map<String, List<String>> firstStart = store.contents();
      final Gate first = new Gate();
      final Future<BackupSummary> firstRun =
          threads.submit(() -> BackupManager.backupDatabase(store.path(), backupDir(), first));
      first.awaitStarted(firstRun);

      store.commit("one", "between the starts");
      store.create("late");
      store.commit("late", "between the starts");
      final Map<String, List<String>> secondStart = store.contents();
      final Gate second = new Gate();
      final Future<BackupSummary> secondRun =
          threads.submit(() -> BackupManager.backupDatabase(store.path(), secondBackup, second));
      second.awaitStarted(secondRun);
      store.commit("one", "after both starts");

      final Gate earlier = firstFinishesFirst
          ? first
          : second;
      earlier.finish.countDown();
      (firstFinishesFirst
          ? firstRun
          : secondRun).get();

      assertInProgress(assertThrows(IllegalStateException.class, () -> store.drop("one")), "one");
      if (firstFinishesFirst) {
        assertInProgress(assertThrows(IllegalStateException.class, () -> store.drop("late")), "late");
      } else {
        store.drop("late"); // only the finished second backup had pinned it
      }
      first.finish.countDown();
      second.finish.countDown();

      assertEquals(Map.of("one", 3, "two", 3), manifest(firstRun.get().resources()));
      assertEquals(Map.of("one", 4, "two", 3, "late", 1), manifest(secondRun.get().resources()));
      assertEquals(firstStart, store.restoredContents(backupDir(), tempDir.resolve("first-restored")));
      assertEquals(secondStart, store.restoredContents(secondBackup, tempDir.resolve("second-restored")));
      store.drop("one");
      store.drop("two");
    }
  }

  /** Holds a backup right after its start until {@code finish} opens. */
  private static final class Gate implements BackupProgress {
    private final CountDownLatch started = new CountDownLatch(1);
    private final CountDownLatch finish = new CountDownLatch(1);

    @Override
    public void started() {
      started.countDown();
      try {
        finish.await();
      } catch (final InterruptedException e) {
        throw new AssertionError(e);
      }
    }

    void awaitStarted(final Future<?> run) throws Exception {
      while (started.getCount() > 0) {
        if (run.isDone()) {
          run.get();
        }
        Thread.onSpinWait();
      }
    }
  }

  @Test
  @DisplayName("TXN-614: starts of one database do not overlap, so neither fails on the other's writer locks")
  void concurrentStartsBothSucceed() throws Exception {
    final Path secondBackup = tempDir.resolve("second");
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService threads = Executors.newSingleThreadExecutor()) {
      final AtomicReference<Thread> secondThread = new AtomicReference<>();
      final AtomicReference<Future<BackupSummary>> secondRun = new AtomicReference<>();
      final AtomicBoolean firstSelecting = new AtomicBoolean(true);
      final AtomicBoolean secondSelectedEarly = new AtomicBoolean();
      final BackupSummary first = BackupManager.backupDatabase(store.path(), backupDir(), new BackupProgress() {
        @Override
        public void selected() {
          if (secondRun.get() != null) {
            return;
          }
          secondRun.set(threads.submit(() -> {
            secondThread.set(Thread.currentThread());
            return BackupManager.backupDatabase(store.path(), secondBackup, new BackupProgress() {
              @Override
              public void selected() {
                secondSelectedEarly.compareAndSet(false, firstSelecting.get());
              }
            });
          }));
          awaitBlocked(secondThread, secondRun.get());
          firstSelecting.set(false);
        }
      });
      assertEquals(manifest(first.resources()), manifest(secondRun.get().get().resources()));
      assertFalse(secondSelectedEarly.get(), "the second backup selects nothing while the first one selects");
    }
  }

  /** Returns once {@code thread} waits inside its backup, or the backup ended. */
  private static void awaitBlocked(final AtomicReference<Thread> thread, final Future<?> run) {
    while (!run.isDone()) {
      final Thread candidate = thread.get();
      if (candidate != null && candidate.getState() == Thread.State.WAITING) {
        return;
      }
      Thread.onSpinWait();
    }
  }

  @Test
  @DisplayName("TXN-614: a backup interrupted while another one starts ends without disturbing it")
  void interruptionWhileWaitingToStartIsPreserved() throws Exception {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService threads = Executors.newSingleThreadExecutor()) {
      final Path secondBackup = tempDir.resolve("second");
      final AtomicBoolean once = new AtomicBoolean();
      final AtomicBoolean interruptKept = new AtomicBoolean();
      final BackupSummary first = BackupManager.backupDatabase(store.path(), backupDir(), new BackupProgress() {
        @Override
        public void selected() {
          if (once.getAndSet(true)) {
            return;
          }
          final AtomicReference<Thread> thread = new AtomicReference<>();
          final Future<?> run = threads.submit(() -> {
            thread.set(Thread.currentThread());
            assertThrows(SirixIOException.class, () -> BackupManager.backupDatabase(store.path(), secondBackup));
            interruptKept.set(Thread.interrupted());
          });
          awaitBlocked(thread, run);
          thread.get().interrupt();
          assertDoesNotThrow(() -> run.get());
        }
      });
      assertTrue(interruptKept.get(), "the interrupted caller observes its interrupt status");
      assertFalse(Files.exists(secondBackup), "the interrupted backup leaves no target");
      assertBackupClosedItsHandle(store);
      assertEquals(Map.of("one", 3, "two", 3), manifest(first.resources()));
      store.drop("one");
    }
  }

  @Test
  @DisplayName("TXN-614: closing one backup's pins again leaves the pins of another backup in place")
  void closingPinsAgainReleasesNothingMore() throws InterruptedException {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final BackupPins finished = pinAll(store);
        final BackupPins running = pinAll(store)) {
      finished.close();
      finished.close();
      assertInProgress(assertThrows(IllegalStateException.class, () -> store.drop("one")), "one");
      running.close();
      store.drop("one");
    }
  }

  private static BackupPins pinAll(final BackupTestStore store) throws InterruptedException {
    final BackupPins pins = BackupPins.beginStart(store.database());
    assertEquals(2, pins.pinCurrentResources().added().size());
    pins.endStart();
    return pins;
  }

  /** The store's own handle is the only one: a backup leaves none open. */
  private static void assertBackupClosedItsHandle(final BackupTestStore store) {
    try {
      assertEquals(Set.of(store.database()), DatabasesInternals.getOpenDatabases().get(store.path().toRealPath()));
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  @Test
  @DisplayName("TXN-614: a conditional replacement of a pinned resource is refused whatever its expectation says")
  void aConditionalReplacementIsRefused() {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ResourceReplacement replacement = store.database().beginResourceReplacement("one")) {
      final Map<String, List<String>> atStart = store.contents();
      final int head = atStart.get("one").size();
      final long incarnation = ResourceConfiguration.deserialize(store.resourcePath("one")).getIncarnationId();
      store.create(replacement.stagedResourceName());
      store.commit(replacement.stagedResourceName(), "replacement");
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        final Map<String, Integer> files = BackupTestStore.fileState(store.path());
        for (final int expectedHead : new int[] {head, head - 1}) {
          assertInProgress(
              assertThrows(SirixUsageException.class, () -> replacement.publish(incarnation, expectedHead)), "one");
        }
        assertEquals(files, BackupTestStore.fileState(store.path()));
        assertEquals(atStart, store.contents());
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));

      assertThrows(SirixPreconditionFailedException.class, () -> replacement.publish(incarnation, head - 1));
      replacement.publish(incarnation, head);
      assertEquals(1, store.history("one").size(), "the replacement publishes once the backup has finished");
    }
  }

  @Test
  @DisplayName("TXN-614: a drop decided by a request policy is refused before the policy is given a writer")
  void aDropUnderAPolicyIsRefusedBeforeItsWriterIsAdmitted() {
    final AtomicInteger admitted = new AtomicInteger();
    final ResourceAccessScope.Policy policy = new ResourceAccessScope.Policy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {
        // every database is allowed
      }

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {
        // every resource is allowed
      }

      @Override
      public void checkWrite() {
        // every write is allowed
      }

      @Override
      public boolean checksRemoval(final Path database, final String resource) {
        return true;
      }

      @Override
      public void writerAdmitted(final NodeTrx writer) {
        admitted.incrementAndGet();
      }
    };
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final Map<String, List<String>> atStart = store.contents();
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        final Map<String, Integer> files = BackupTestStore.fileState(store.path());
        assertInProgress(assertThrows(IllegalStateException.class,
            () -> ResourceAccessScope.where(policy).run(() -> store.drop("one"))), "one");
        assertEquals(0, admitted.get(), "nothing is decided about a drop that cannot happen");
        assertEquals(files, BackupTestStore.fileState(store.path()));
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));

      ResourceAccessScope.where(policy).run(() -> store.drop("one"));
      assertEquals(1, admitted.get());
      assertEquals(Set.of("two"), store.contents().keySet(), "the finished backup released its pins");
    }
  }

  @Test
  @DisplayName("TXN-614, CONF-109: the backup holds the persisted settings of its start")
  void settingsPublishedDuringTheCopyStayOut() {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      ResourceConfiguration.publishRequirePreconditions(store.resourcePath("one"), true);
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        ResourceConfiguration.publishRequirePreconditions(store.resourcePath("one"), false);
        ResourceConfiguration.publishRequirePreconditions(store.resourcePath("two"), true);
      }));
      final Path resources = backupDir().resolve("resources");
      assertTrue(ResourceConfiguration.deserialize(resources.resolve("one")).requiresPreconditions());
      assertFalse(ResourceConfiguration.deserialize(resources.resolve("two")).requiresPreconditions());
      assertEquals(store.contents(), store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  @Test
  @DisplayName("TXN-614: a drop that was already waiting when the backup started is refused as well")
  void aDropAdmittedBeforeTheStartIsCheckedAgain() throws Exception {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService other = Executors.newSingleThreadExecutor();
        final ResourceReplacement gateHolder = store.database().beginResourceReplacement("one")) {
      final Map<String, List<String>> atStart = store.contents();
      final AtomicReference<Thread> dropper = new AtomicReference<>();
      final Future<IllegalStateException> drop = other.submit(() -> {
        dropper.set(Thread.currentThread());
        return assertThrows(IllegalStateException.class, () -> store.drop("one"));
      });
      awaitBlocked(dropper, drop);
      assertFalse(drop.isDone(), "test setup: nothing is pinned yet, so the drop waits for the gate");
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        gateHolder.close();
        assertInProgress(assertDoesNotThrow(() -> drop.get(30, TimeUnit.SECONDS)), "one");
        assertEquals(atStart, store.contents());
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  @Test
  @DisplayName("TXN-614: a database removal that was already waiting when the backup started is refused as well")
  void aDatabaseRemovalAdmittedBeforeTheStartIsCheckedAgain() {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService other = Executors.newSingleThreadExecutor();
        final ResourceReplacement gateHolder = store.database().beginResourceReplacement("one")) {
      final Map<String, List<String>> atStart = store.contents();
      final AtomicReference<Thread> remover = new AtomicReference<>();
      final Future<IllegalStateException> removal = other.submit(() -> {
        remover.set(Thread.currentThread());
        return assertThrows(IllegalStateException.class, () -> Databases.removeDatabase(store.path()));
      });
      awaitBlocked(remover, removal);
      assertFalse(removal.isDone(), "test setup: nothing is pinned yet, so the removal waits for the gate");
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        gateHolder.close();
        assertInProgress(assertDoesNotThrow(() -> removal.get(30, TimeUnit.SECONDS)), "source-db");
        assertEquals(atStart, store.contents(), "the open handles stay usable");
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  @Test
  @DisplayName("TXN-614, TXN-613: interrupting a backup that waits for a writer lock keeps the interrupt status")
  void interruptionWhileWaitingForAWriterIsPreserved() throws Exception {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService threads = Executors.newSingleThreadExecutor()) {
      try (final ResourceSession<?, ?> session = store.database().beginResourceSession("two");
          final NodeTrx writer = session.beginNodeTrx()) {
        assertNotNull(writer);
        final AtomicReference<Thread> thread = new AtomicReference<>();
        final Future<Boolean> interruptKept = threads.submit(() -> {
          thread.set(Thread.currentThread());
          assertThrows(SirixThreadedException.class, () -> BackupManager.backupDatabase(store.path(), backupDir()));
          return Thread.interrupted();
        });
        while (!waitsForAWriterLock(thread.get())) {
          assertFalse(interruptKept.isDone(), "test setup: the backup must reach the busy writer lock");
          Thread.onSpinWait();
        }
        thread.get().interrupt();
        assertTrue(interruptKept.get(), "the interrupted caller observes its interrupt status");
      }
      assertFalse(Files.exists(backupDir()));
      store.drop("one");
      store.drop("two");
    }
  }

  private static boolean waitsForAWriterLock(final @Nullable Thread thread) {
    return thread != null && thread.getState() == Thread.State.TIMED_WAITING
        && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("beginNodeTrx"));
  }

  @Test
  @DisplayName("TXN-614: the copied stores keep the permissions of their source")
  void copiedStoresKeepTheirPermissions() throws IOException {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final Path relative = Path.of("resources", "one", "data", "sirix.data");
      final Path source = store.path().resolve(relative);
      assumeTrue(Files.getFileAttributeView(source, PosixFileAttributeView.class) != null);
      final Set<PosixFilePermission> ownerOnly = PosixFilePermissions.fromString("rw-------");
      Files.setPosixFilePermissions(source, ownerOnly);
      BackupManager.backupDatabase(store.path(), backupDir());
      assertEquals(ownerOnly, Files.getPosixFilePermissions(backupDir().resolve(relative)));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"selected", "started", "one", "two"})
  @DisplayName("TXN-614: a backup that fails at any step releases its pins and writers")
  void aFailedBackupReleasesItsPins(final String step) {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final IllegalArgumentException failure = new IllegalArgumentException("injected at " + step);
      final IllegalArgumentException thrown = assertThrows(IllegalArgumentException.class,
          () -> BackupManager.backupDatabase(store.path(), backupDir(), new BackupProgress() {
            @Override
            public void selected() {
              failAt("selected");
            }

            @Override
            public void started() {
              failAt("started");
            }

            @Override
            public void copying(final String resourceName) {
              assertInProgress(assertThrows(IllegalStateException.class, () -> store.drop(resourceName)), resourceName);
              failAt(resourceName);
            }

            private void failAt(final String reached) {
              if (reached.equals(step)) {
                throw failure;
              }
            }
          }));
      assertEquals(failure, thrown);
      assertFalse(Files.exists(backupDir()), "a failed backup removes its target");
      assertBackupClosedItsHandle(store);
      assertEquals(4, store.commit("one", "after the failure"), "the writer lock is free");
      store.drop("one");
      store.drop("two");
      assertEquals(Map.of(), store.contents());
    }
  }

  @Test
  @DisplayName("TXN-614: a start refused by an open writer releases the pins it already took")
  void aRefusedStartReleasesItsPins() {
    try (final BackupTestStore store = twoResources(Model.JSON);
        final ExecutorService other = Executors.newSingleThreadExecutor()) {
      try (final ResourceSession<?, ?> session = store.database().beginResourceSession("two");
          final NodeTrx writer = session.beginNodeTrx()) {
        assertNotNull(writer);
        assertThrows(SirixUsageException.class, () -> BackupManager.backupDatabase(store.path(), backupDir()));
      }
      assertFalse(Files.exists(backupDir()));
      final Future<BackupSummary> next =
          other.submit(() -> BackupManager.backupDatabase(store.path(), tempDir.resolve("next")));
      assertEquals(Map.of("one", 3, "two", 3),
          manifest(assertDoesNotThrow(() -> next.get(30, TimeUnit.SECONDS)).resources()));
      store.drop("one");
      store.drop("two");
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  @Verifies("TXN-404")
  @DisplayName("TXN-614, TXN-404: truncating below a pin is refused until the backup has ended")
  void aTruncateBelowThePinIsRefused(final Model model) {
    try (final BackupTestStore store = twoResources(model)) {
      final Map<String, List<String>> atStart = store.contents();
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        store.commit("two", "after the start");
        final SirixRevisionInUseException refusal =
            assertThrows(SirixRevisionInUseException.class, () -> store.truncate("two", 2));
        assertEquals(List.of(3), refusal.getReaders().stream().map(OpenReader::revision).toList());
        assertTrue(refusal.getMessage().contains("backup"), refusal::getMessage);
        assertEquals(4, store.history("two").size(), "nothing was changed");
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
      store.truncate("two", 2);
      assertEquals(atStart.get("two").subList(0, 2), store.history("two"));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"sirix.data", "sirix.revisions"})
  @DisplayName("TXN-614: a history changed behind the database never becomes a backup of the pinned revision")
  void aHistoryChangedBehindTheDatabaseFailsTheBackup(final String file) {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final Path changed = store.resourcePath("two").resolve("data").resolve(file);
      final SirixIOException failure = assertThrows(SirixIOException.class,
          () -> BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
            try (final FileChannel channel = FileChannel.open(changed, StandardOpenOption.WRITE)) {
              if (file.equals("sirix.data")) {
                channel.truncate(IOStorage.DATA_REGION_START);
              } else {
                channel.write(ByteBuffer.wrap(new byte[8]), IOStorage.revisionsFileOffset(3));
              }
            } catch (final IOException e) {
              throw new UncheckedIOException(e);
            }
          })));
      assertTrue(failure.getMessage().contains("two"), failure::getMessage);
      assertFalse(Files.exists(backupDir()));
      store.drop("two");
    }
  }

  @Test
  @DisplayName("TXN-614: truncating only revisions made after the start leaves the backup exact")
  void aTruncateBackToThePinKeepsTheBackup() {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final Map<String, List<String>> atStart = store.contents();
      BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        store.commit("two", "discarded");
        store.truncate("two", 3);
        store.commit("two", "reissued");
      }));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  @Test
  @DisplayName("TXN-614: an uncommitted writer opened during the copy leaves no trace in the backup")
  void anOpenWriterDuringTheCopyIsNotBackedUp() {
    try (final BackupTestStore store = twoResources(Model.JSON)) {
      final Map<String, List<String>> atStart = store.contents();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store.path());
          final JsonResourceSession session = database.beginResourceSession("one")) {
        final AtomicReference<JsonNodeTrx> open = new AtomicReference<>();
        BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
          open.set(session.beginNodeTrx());
          open.get().moveToDocumentRoot();
          open.get().moveToFirstChild();
          open.get().remove();
        }));
        open.get().rollback();
        open.get().close();
      }
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  @Test
  @DisplayName("TXN-614, TXN-613: the hidden derived store is copied at the head it had at the start")
  void derivedStateIsCopiedAtItsPinnedHead() throws IOException {
    final Path source = tempDir.resolve("temporal-db");
    final String derived = "records" + DerivedIndexMaintainer.SUFFIX;
    try (final BackupTestStore store = new BackupTestStore(Model.JSON, source)) {
      createTemporal(store, "records", true);
      createTemporal(store, "plain", false);
      final Map<String, List<String>> atStart = store.contents();
      final int derivedHead = derivedHead(store, "records");
      final Path derivedData = Path.of("resources", derived, "data", "sirix.data");
      final BackupSummary summary = BackupManager.backupDatabase(source, backupDir(), new BackupProgress() {
        @Override
        public void copying(final String resourceName) {
          // The source and its derived store both advance; the plain resource gains a derived store.
          commitTemporal(store, "records");
          declareAggregate(store, "plain");
          assertTrue(Files.exists(store.resourcePath("plain" + DerivedIndexMaintainer.SUFFIX)));
          assertTrue(derivedHead(store, "records") > derivedHead);
        }
      });
      assertEquals(Map.of("records", 2, "plain", 2), manifest(summary.resources()));
      assertEquals(Map.of(derived, derivedHead), manifest(summary.derivedResources()));
      assertFalse(entryNames(backupDir().resolve("resources")).contains("plain" + DerivedIndexMaintainer.SUFFIX));
      assertTrue(hasFileOfALaterRevision(store.resourcePath("plain"), 2), "test setup: a later index catalogue");
      assertFalse(hasFileOfALaterRevision(backupDir().resolve("resources").resolve("plain"), 2));
      assertTrue(entryNames(backupDir().resolve("resources").resolve("records").resolve("indexes")).contains("2.xml"));

      // Everything the copy holds is what the source's derived store holds up to the pinned revision.
      final byte[] copied = Files.readAllBytes(backupDir().resolve(derivedData));
      final byte[] live = Files.readAllBytes(source.resolve(derivedData));
      assertTrue(copied.length < live.length, "test setup: the live derived store has grown");
      assertArrayEquals(Arrays.copyOfRange(live, 12288, copied.length),
          Arrays.copyOfRange(copied, 12288, copied.length));

      final Path restored = tempDir.resolve("restored");
      final BackupSummary restore = BackupManager.restoreDatabase(backupDir(), restored);
      assertEquals(Map.of(derived, derivedHead), manifest(restore.derivedResources()));
      try (final BackupTestStore copy = new BackupTestStore(Model.JSON, restored)) {
        assertEquals(atStart, copy.contents());
        assertEquals(derivedHead, derivedHead(copy, "records"), "the restored derived store is current, not rebuilt");
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  @DisplayName("TXN-614: what a killed backup or restore leaves behind is refused as a database")
  void anUnfinishedTargetIsNotADatabase(final Model model) {
    final Path restored = tempDir.resolve("restored");
    try (final BackupTestStore store = twoResources(model)) {
      final List<String> steps = new ArrayList<>();
      final BackupProgress killed = new BackupProgress() {
        @Override
        public void copying(final String resourceName) {
          requireRefused(backupDir(), resourceName);
        }

        @Override
        public void completing() {
          requireRefused(Files.exists(restored)
              ? restored
              : backupDir(), "completing");
        }

        /** What is on disk now is what a process killed at this step leaves. */
        private void requireRefused(final Path target, final String step) {
          steps.add(step);
          final Path left = tempDir.resolve("left-" + steps.size());
          copyDirectory(target, left);
          assertThrows(SirixUsageException.class,
              () -> BackupManager.restoreDatabase(left, tempDir.resolve("from-" + left.getFileName())), step);
        }
      };
      BackupManager.backupDatabase(store.path(), backupDir(), killed);
      BackupManager.restoreDatabase(backupDir(), restored, killed);
      assertEquals(List.of("completing", "completing"),
          steps.stream().filter(step -> step.equals("completing")).toList());
      assertEquals(4, steps.size(), "both resources and both ends were seen");
    }
  }

  private static void copyDirectory(final Path from, final Path to) {
    try (final Stream<Path> files = Files.walk(from)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        Files.copy(file, to.resolve(from.relativize(file)));
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  @Verifies("TXN-404")
  @DisplayName("TXN-614, TXN-613: rewinding the derived store after a truncate keeps its pinned head")
  void aRewindOfTheDerivedStoreKeepsItsPinnedHead() {
    final String derived = "records" + DerivedIndexMaintainer.SUFFIX;
    try (final BackupTestStore store = new BackupTestStore(Model.JSON, tempDir.resolve("temporal-db"))) {
      createTemporal(store, "records", true);
      final Map<String, List<String>> atStart = store.contents();
      final int derivedHead = derivedHead(store, "records");
      final BackupSummary summary = BackupManager.backupDatabase(store.path(), backupDir(), onStart(() -> {
        commitTemporal(store, "records");
        assertTrue(derivedHead(store, "records") > derivedHead);
        store.truncate("records", 2);
        assertEquals(derivedHead, derivedHead(store, "records"));
        commitTemporal(store, "records");
        assertTrue(derivedHead(store, "records") > derivedHead);
      }));
      assertEquals(Map.of(derived, derivedHead), manifest(summary.derivedResources()));
      assertEquals(atStart, store.restoredContents(backupDir(), tempDir.resolve("restored")));
    }
  }

  private static int derivedHead(final BackupTestStore store, final String name) {
    try (final ResourceSession<?, ?> session = store.database().beginResourceSession(name)) {
      DerivedIndexTestSupport.await(session);
      final DerivedIndexMaintainer.Resource resource = ((AbstractResourceSession<?, ?>) session).getDerivedResource();
      try (final StorageEngineReader reader = installed(resource).openSummaryReader()) {
        return reader.getRevisionNumber();
      }
    }
  }

  private static DerivedIndexMaintainer.Resource installed(final DerivedIndexMaintainer.Resource resource) {
    assertNotNull(resource, "the derived resource is installed");
    return resource;
  }

  private static void createTemporal(final BackupTestStore store, final String name, final boolean aggregate) {
    store.database()
         .createResource(ResourceConfiguration.newBuilder(name)
                                              .storageType(StorageType.FILE_CHANNEL)
                                              .validTimePaths("lo", "hi")
                                              .storeDiffs(false)
                                              .build());
    try (final JsonResourceSession session = (JsonResourceSession) store.database().beginResourceSession(name);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
          [{"g":1,"n":10,"lo":"2024-01-01T00:00:00Z","hi":"2025-01-01T00:00:00Z"}]
          """), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    if (aggregate) {
      declareAggregate(store, name);
    } else {
      commitTemporal(store, name);
    }
  }

  private static void declareAggregate(final BackupTestStore store, final String name) {
    try (final JsonResourceSession session = (JsonResourceSession) store.database().beginResourceSession(name)) {
      if (((AbstractResourceSession<?, ?>) session).getDerivedResource() != null) {
        return;
      }
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        final IndexDef projection = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
            List.of(parse("/[]/g", PathParser.Type.JSON), parse("/[]/n", PathParser.Type.JSON),
                parse("/[]/lo", PathParser.Type.JSON), parse("/[]/hi", PathParser.Type.JSON)),
            List.of(Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(projection), writer);
        TemporalAggregateDeclarations.declare(session.getWtxIndexController(writer.getRevisionNumber()), writer, "/[]",
            List.of("g"), List.of("sum(n)"));
        writer.commit();
      }
      DerivedIndexTestSupport.await(session);
    }
  }

  private static void commitTemporal(final BackupTestStore store, final String name) {
    try (final JsonResourceSession session = (JsonResourceSession) store.database().beginResourceSession(name);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.moveToRightSibling();
      writer.moveToFirstChild();
      writer.setNumberValue(session.getMostRecentRevisionNumber() * 100);
      writer.commit();
      DerivedIndexTestSupport.await(session);
    }
  }
}
