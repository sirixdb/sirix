package io.sirix.backup;

import io.sirix.backup.BackupManager.BackupSummary;
import io.sirix.backup.BackupManager.ResourceSummary;
import io.sirix.backup.BackupTestStore.Model;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.Tuple.Tuple2;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-614 as a model: over any interleaving of create, commit, revert, truncate, drop and the steps
 * of up to two overlapping backups, a backup holds exactly the model state at its start, a drop is
 * refused exactly while a running backup pins the resource, and a truncate exactly while one pins a
 * later revision of it (TXN-404).
 *
 * <p>
 * Each backup runs on its own thread and stops at every step it reports, so only one thread moves
 * at a time and every interleaving is replayed exactly.
 */
final class BackupStartSnapshotPropertyTest {

  private static final List<String> NAMES = List.of("a", "b", "c");

  enum Operation {
    CREATE, COMMIT, REVERT, TRUNCATE, DROP, STEP_BACKUP
  }

  /**
   * One operation; {@code target} selects the resource or, for a backup step, the backup, and
   * {@code revision} the revision to revert or truncate to.
   */
  record Step(Operation operation, int target, int revision) {
  }

  @Provide
  Arbitrary<List<Step>> histories() {
    final Arbitrary<Operation> operations = Arbitraries.frequency(weighted(2, Operation.CREATE),
        weighted(4, Operation.COMMIT), weighted(2, Operation.REVERT), weighted(2, Operation.TRUNCATE),
        weighted(3, Operation.DROP), weighted(5, Operation.STEP_BACKUP));
    return Combinators.combine(operations, Arbitraries.integers().between(0, 5), Arbitraries.integers().between(0, 20))
                      .as(Step::new)
                      .list()
                      .ofMinSize(5)
                      .ofMaxSize(40);
  }

  @Provide
  Arbitrary<Integer> windows() {
    return Arbitraries.of(1, 3, 8);
  }

  private static Tuple2<Integer, Operation> weighted(final int weight, final Operation operation) {
    return Tuple.of(weight, operation);
  }

  @Property(tries = 40)
  @Verifies(value = "TXN-614", kind = "property")
  @Verifies(value = "TXN-404", kind = "property")
  void everyBackupHoldsTheModelStateOfItsStart(@ForAll final Model model, @ForAll final VersioningType versioning,
      @ForAll("windows") final int window, @ForAll("histories") final List<Step> history) throws Exception {
    final Path root = Files.createTempDirectory("sirix-backup-property-");
    try (final BackupTestStore store = new BackupTestStore(model, root.resolve("db")).versionedBy(versioning,
        // A window of 1 fails for these two with the first commit, backup or not.
        versioning == VersioningType.FULL || versioning == VersioningType.DIFFERENTIAL
            ? window
            : Math.max(2, window));
        final ExecutorService threads = Executors.newFixedThreadPool(2)) {
      final Run run = new Run(store, root, threads);
      try {
        for (final Step step : history) {
          run.apply(step);
        }
        run.finishAll();
      } catch (final Exception | Error failure) {
        threads.shutdownNow(); // a backup waiting for its next step would keep this from ending
        throw failure;
      }
      run.verify();
    } finally {
      SirixFiles.recursiveRemove(root);
    }
  }

  private static final class Run {
    private final BackupTestStore store;
    private final Path root;
    private final ExecutorService threads;
    private final Map<String, List<String>> model = new TreeMap<>();
    private final SteppedBackup[] slots = new SteppedBackup[2];
    private final List<SteppedBackup> finished = new ArrayList<>();
    private int counter;

    Run(final BackupTestStore store, final Path root, final ExecutorService threads) {
      this.store = store;
      this.root = root;
      this.threads = threads;
    }

    void apply(final Step step) throws Exception {
      final String name = NAMES.get(step.target() % NAMES.size());
      switch (step.operation()) {
        case CREATE -> assertEquals(model.putIfAbsent(name, new ArrayList<>()) == null, store.create(name));
        case COMMIT -> {
          if (model.containsKey(name)) {
            store.commit(name, "v" + counter++);
            model.get(name).add(store.history(name).getLast());
          }
        }
        case REVERT -> {
          if (model.containsKey(name) && !model.get(name).isEmpty()) {
            final List<String> revisions = model.get(name);
            final int revision = 1 + step.revision() % revisions.size();
            store.revert(name, revision);
            revisions.add(revisions.get(revision - 1));
            assertEquals(revisions, store.history(name));
          }
        }
        case TRUNCATE -> {
          if (model.containsKey(name) && !model.get(name).isEmpty()) {
            truncate(name, 1 + step.revision() % model.get(name).size());
          }
        }
        case DROP -> drop(name);
        case STEP_BACKUP -> stepBackup(step.target() % slots.length);
      }
      assertEquals(model.keySet(), store.contents().keySet());
    }

    /** TXN-404: refused exactly while a started backup holds a later revision. */
    private void truncate(final String name, final int revision) {
      final List<String> revisions = model.get(name);
      if (isHeldAbove(name, revision)) {
        assertThrows(SirixRevisionInUseException.class, () -> store.truncate(name, revision));
      } else {
        store.truncate(name, revision);
        revisions.subList(revision, revisions.size()).clear();
      }
      assertEquals(revisions, store.history(name));
    }

    private boolean isHeldAbove(final String name, final int revision) {
      for (final SteppedBackup backup : slots) {
        if (backup != null && backup.expected != null && backup.expected.containsKey(name)
            && backup.expected.get(name).size() > revision) {
          return true;
        }
      }
      return false;
    }

    private void drop(final String name) {
      if (isPinned(name)) {
        final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> store.drop(name));
        assertTrue(refusal.getMessage().contains("backup in progress"), refusal::getMessage);
        assertEquals(model.get(name), store.history(name));
      } else {
        store.drop(name);
        model.remove(name);
      }
    }

    private boolean isPinned(final String name) {
      for (final SteppedBackup backup : slots) {
        if (backup != null && backup.pinned.contains(name)) {
          return true;
        }
      }
      return false;
    }

    private void stepBackup(final int slot) throws Exception {
      final SteppedBackup other = slots[1 - slot];
      if (slots[slot] == null) {
        if (other != null && other.expected == null) {
          return; // starts are serialised: this one would wait for the other's
        }
        slots[slot] = new SteppedBackup(store, root.resolve("backup-" + counter++), threads);
        // The first listing pins what exists now; the start instant can follow later.
        slots[slot].pinned.addAll(model.keySet());
      }
      final SteppedBackup backup = slots[slot];
      final boolean running = backup.resume();
      if (backup.started && backup.expected == null) {
        // Only the backup moved since the last step, so its start saw exactly the current model.
        backup.expected = copyOf(model);
        backup.pinned.addAll(model.keySet());
      }
      if (!running) {
        finished.add(backup);
        slots[slot] = null;
      }
    }

    void finishAll() throws Exception {
      for (int slot = 0; slot < slots.length; slot++) {
        while (slots[slot] != null) {
          stepBackup(slot);
        }
      }
    }

    void verify() throws Exception {
      for (final SteppedBackup backup : finished) {
        final BackupSummary summary = backup.run.get();
        final Map<String, Integer> manifest = new TreeMap<>();
        for (final ResourceSummary resource : summary.resources()) {
          manifest.put(resource.resourceName(), resource.mostRecentRevision());
        }
        final Map<String, Integer> expected = new TreeMap<>();
        backup.expected.forEach((name, revisions) -> expected.put(name, revisions.size()));
        assertEquals(expected, manifest);
        assertEquals(backup.expected, store.restoredContents(backup.target,
            backup.target.resolveSibling(backup.target.getFileName() + "-restored")));
      }
      assertEquals(model, store.contents());
      for (final String name : List.copyOf(model.keySet())) {
        store.drop(name); // no finished backup keeps a pin
      }
    }

    private static Map<String, List<String>> copyOf(final Map<String, List<String>> state) {
      final Map<String, List<String>> copy = new TreeMap<>();
      state.forEach((name, revisions) -> copy.put(name, List.copyOf(revisions)));
      return copy;
    }
  }

  /** A backup that stops at its first listing, at its start and before each resource it copies. */
  private static final class SteppedBackup implements BackupProgress {
    private final SynchronousQueue<Boolean> stopped = new SynchronousQueue<>();
    private final SynchronousQueue<Boolean> resumed = new SynchronousQueue<>();
    private final Set<String> pinned = new TreeSet<>();
    private final Path target;
    private final BackupTestStore store;
    private final ExecutorService threads;
    private Map<String, List<String>> expected;
    private Future<BackupSummary> run;
    private boolean selectedOnce;
    private boolean started;

    SteppedBackup(final BackupTestStore store, final Path target, final ExecutorService threads) {
      this.store = store;
      this.target = target;
      this.threads = threads;
    }

    /** Runs the backup to its next stop; {@code false} once it has ended. */
    boolean resume() throws Exception {
      if (run == null) {
        run = threads.submit(() -> BackupManager.backupDatabase(store.path(), target, this));
      } else {
        resumed.put(true);
      }
      while (stopped.poll(1, TimeUnit.MILLISECONDS) == null) {
        if (run.isDone()) {
          run.get();
          return false;
        }
      }
      return true;
    }

    private void stop() {
      try {
        stopped.put(true);
        resumed.take();
      } catch (final InterruptedException e) {
        throw new AssertionError(e);
      }
    }

    @Override
    public void selected() {
      // Later listings run with writer locks held, where a commit would wait instead of interleave.
      if (!selectedOnce) {
        selectedOnce = true;
        stop();
      }
    }

    @Override
    public void started() {
      started = true;
      stop();
    }

    @Override
    public void copying(final String resourceName) {
      stop();
    }
  }
}
