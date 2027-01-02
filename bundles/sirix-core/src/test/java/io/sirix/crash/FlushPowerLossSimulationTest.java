package io.sirix.crash;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.crash.FlushHistory.Action;
import io.sirix.crash.FlushHistory.Step;
import io.sirix.crash.FlushHistory.Store;
import io.sirix.crash.PowerLossRecorder.Milestone;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.TargetFile;
import io.sirix.crash.PowerLossSimulationTest.CrashCandidate;
import io.sirix.index.hot.ExhaustiveStructuralChecks;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TXN-314 with TXN-302 and TXN-303: the power fails at every write and every sync of a history that
 * flushes, holds pages back, rolls back and commits. Every state the files can have then opens at
 * the acknowledged revision or at the one that was being committed, all its revisions and their
 * path summaries read as the model says, and a writer goes on from there.
 *
 * <p>
 * Opt-in like {@link PowerLossSimulationTest}, with {@code -Dsirix.crash.run=true}. The number of
 * histories for each store is {@code -Dsirix.crash.flush.histories}.
 */
@Verifies("TXN-302")
@Verifies("TXN-303")
@Verifies("TXN-314")
@ExtendWith(ExhaustiveStructuralChecks.class)
final class FlushPowerLossSimulationTest {

  private static final int HISTORIES = Integer.getInteger("sirix.crash.flush.histories", 1);

  private static final int STEPS = 14;

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (int history = 0; history < HISTORIES; history++) {
      long seed = 31L * history;
      for (final VersioningType versioning : VersioningType.values()) {
        for (final boolean json : new boolean[] {true, false}) {
          final HashType hash = (history & 1) == 0
              ? HashType.NONE
              : HashType.ROLLING;
          stores.add(Arguments.of(new Store(json, versioning, hash, 150), seed));
        }
        seed++;
      }
    }
    return stores.stream();
  }

  @ParameterizedTest
  @MethodSource("stores")
  // Sonar S2093: the inner statement closes the history; the outer one undoes what surrounds it.
  @SuppressWarnings("java:S2093")
  void aPowerLossAtAnyWriteOrSyncLosesNothingThatWasCommitted(final Store store, final long seed) throws IOException {
    assumeTrue("true".equals(System.getProperty("sirix.crash.run")), "opt-in via -Dsirix.crash.run=true");

    final Path recorded = directory.resolve("recorded");
    final PowerLossRecorder recorder = new PowerLossRecorder();
    final FlushHistory history;
    PowerLossRecordingStorage.install(recorded, recorder);
    try {
      history = new FlushHistory(recorded, store, revision -> recorder.mark("revision " + revision, revision));
      try (history) {
        history.run(steps(seed));
      }
    } finally {
      PowerLossRecordingStorage.uninstall();
    }

    final List<Op> ops = recorder.snapshotOps();
    final List<Milestone> milestones = recorder.snapshotMilestones();
    final Random random = new Random(seed);
    int crashes = 0;
    // From the first commit on; before it there is nothing a crash could lose.
    for (long instant = milestones.getFirst().lastSeqInclusive() + 1; instant < ops.size(); instant++) {
      for (final CrashCandidate crash : crashes(ops, instant, random)) {
        verify(recorded, store, history, ops, milestones, crash);
        crashes++;
      }
    }
    assertTrue(crashes > 50, crashes + " crashes");
    System.out.println("FLUSH-POWER-LOSS " + store + " seed=" + seed + " flushes=" + history.flushes() + " revisions="
        + history.revisions().size() + " operations=" + ops.size() + " crashes=" + crashes);
  }

  /**
   * Imports with flushes around them, then whatever comes; at least one rollback and three commits.
   */
  private static List<Step> steps(final long seed) {
    final Random random = new Random(seed);
    final Action[] others = {Action.IMPORT, Action.IMPORT, Action.SET, Action.SET_LONG, Action.REWRITE, Action.RENAME,
        Action.ADD, Action.REMOVE_VALUE, Action.REMOVE_ROW, Action.FLUSH, Action.FLUSH, Action.COMMIT, Action.REOPEN};
    final List<Step> steps = new ArrayList<>();
    for (int i = 0; i < STEPS; i++) {
      final Action action = switch (i) {
        case 0, 6 -> Action.IMPORT;
        case 1, 7 -> Action.FLUSH;
        case 4, 9 -> Action.COMMIT;
        case 11 -> Action.ROLLBACK;
        default -> others[random.nextInt(others.length)];
      };
      steps.add(new Step(action, 1 + random.nextInt(15), random.nextLong()));
    }
    return steps;
  }

  /**
   * The states after a power loss at one operation: of the writes no sync covers yet none, all or any
   * half reached the disk, or all with the last one torn.
   */
  private static List<CrashCandidate> crashes(final List<Op> ops, final long instant, final Random random) {
    final List<Op> inFlight = PowerLossSimulationTest.inFlightOps(ops, instant);
    if (inFlight.isEmpty()) {
      return new ArrayList<>(List.of(new CrashCandidate(instant, Set.of(), Map.of(), instant + ": quiet")));
    }
    final Set<Long> all = new HashSet<>();
    final Set<Long> some = new HashSet<>();
    for (final Op op : inFlight) {
      all.add(op.seq);
      if (random.nextBoolean()) {
        some.add(op.seq);
      }
    }
    final List<CrashCandidate> crashes = new ArrayList<>();
    crashes.add(new CrashCandidate(instant, Set.of(), Map.of(), instant + ": none"));
    crashes.add(new CrashCandidate(instant, all, Map.of(), instant + ": all"));
    if (some.size() < all.size() && !some.isEmpty()) {
      crashes.add(new CrashCandidate(instant, some, Map.of(), instant + ": some " + some));
    }
    final Op last = inFlight.getLast();
    if (last.bytes != null && last.bytes.length > 1) {
      final Set<Long> others = new HashSet<>(all);
      others.remove(last.seq);
      final int torn = 1 + random.nextInt(last.bytes.length - 1);
      crashes.add(new CrashCandidate(instant, others, Map.of(last.seq, torn), instant + ": torn at " + torn));
    }
    return crashes;
  }

  private void verify(final Path recorded, final Store store, final FlushHistory history, final List<Op> ops,
      final List<Milestone> milestones, final CrashCandidate crash) throws IOException {
    final Milestone acknowledged = PowerLossSimulationTest.effectiveAckedMilestone(milestones, ops, crash);
    assertNotNull(acknowledged);
    final Milestone attempted = PowerLossSimulationTest.firstMilestoneAfter(milestones, crash.crashSeq());
    final int least = acknowledged.acknowledgedRevision();
    final int most = attempted == null
        ? milestones.getLast().acknowledgedRevision()
        : attempted.acknowledgedRevision();
    final Path state = directory.resolve("state");
    PowerLossSimulationTest.writeStateDir(recorded, state, bytes(ops, TargetFile.DATA, crash),
        bytes(ops, TargetFile.REVISIONS, crash), attempted != null);
    try {
      final int newest = FlushHistory.verify(state, store, history.revisions(), least, most);
      FlushHistory.verifyRecovery(state, store, history.revisions(), newest);
    } catch (final RuntimeException | AssertionError failure) {
      throw new AssertionError(store + ", power loss at " + crash.label() + " of " + ops.size() + ", acknowledged "
          + least + ", attempted " + most, failure);
    } finally {
      Databases.clearGlobalCaches();
      PowerLossSimulationTest.dropPerPathRegistryEntries(state);
      PowerLossSimulationTest.deleteRecursive(state);
    }
    assertTrue(Files.notExists(state));
  }

  private static byte[] bytes(final List<Op> ops, final TargetFile file, final CrashCandidate crash) {
    return CrashStateMaterializer.materialize(ops, file, crash.crashSeq(), crash.appliedInFlight(), crash.torn());
  }
}
