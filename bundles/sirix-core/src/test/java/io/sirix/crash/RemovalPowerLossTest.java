/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.RemovalStore;
import io.sirix.access.trx.node.RemovalStore.Change;
import io.sirix.access.trx.node.RemovalStore.Content;
import io.sirix.access.trx.node.RemovalStore.Kind;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.NodeTrx;
import io.sirix.crash.PowerLossRecorder.Milestone;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.TargetFile;
import io.sirix.crash.PowerLossSimulationTest.CrashCandidate;
import io.sirix.index.IndexType;
import io.sirix.index.hot.ExhaustiveStructuralChecks;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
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
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-710 and TXN-711 with TXN-302: the power fails while a large subtree is removed, or while
 * indexes are created, or while either is committed. The files then open at the revision before,
 * whole, or at the one of the change once its commit may have reached them, and the next writer can
 * make the change. What a crash leaves of a spill file means nothing.
 *
 * <p>
 * Instants are sampled; {@code -Dsirix.crash.run=true} takes every one.
 */
@ExtendWith(ExhaustiveStructuralChecks.class)
final class RemovalPowerLossTest {

  /** Enough for a flush: without an index only the pages of the document count. */
  private static final int RECORDS = 7_000;

  private static final int INDEXED_RECORDS = 1_500;

  private static final int INSTANTS = "true".equals(System.getProperty("sirix.crash.run"))
      ? Integer.MAX_VALUE
      : 10;

  @TempDir
  Path directory;

  @AfterEach
  void restoreTheBound() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  static Stream<Arguments> removals() {
    final List<Arguments> removals = new ArrayList<>();
    for (final AfterCommitState mode : new AfterCommitState[] {AfterCommitState.KEEP_OPEN,
        AfterCommitState.KEEP_OPEN_ASYNC_FLUSH}) {
      for (final VersioningType versioning : VersioningType.values()) {
        final boolean xml = (versioning.ordinal() & 1) == 0;
        removals.add(Arguments.of(new Kind(xml, HashType.ROLLING, versioning, true, false), mode));
        removals.add(Arguments.of(new Kind(!xml, HashType.ROLLING, versioning, false, false), mode));
      }
    }
    return removals.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("removals")
  @Verifies("TXN-710")
  @Verifies("TXN-302")
  @DisplayName("a power loss in the middle of a removal leaves the revision before whole")
  void aPowerLossDuringARemovalLosesNothing(final Kind kind, final AfterCommitState mode) throws IOException {
    losesNothing(kind, mode, kind.indexes()
        ? INDEXED_RECORDS
        : RECORDS, (store, wtx) -> store.change(wtx, Change.REMOVE));
  }

  static Stream<Arguments> creations() {
    return removals().filter(arguments -> !((Kind) arguments.get()[0]).indexes());
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("creations")
  @Verifies("TXN-711")
  @Verifies("TXN-302")
  @DisplayName("a power loss while indexes are created leaves the revision before whole and without them")
  void aPowerLossDuringTheCreationOfIndexesLosesNothing(final Kind kind, final AfterCommitState mode)
      throws IOException {
    losesNothing(kind, mode, RECORDS,
        (store, wtx) -> store.createIndexes(wtx, List.of(IndexType.CAS, IndexType.PATH, IndexType.NAME)));
  }

  // Sonar S2093: the recorder has to stay installed until the store is closed.
  @SuppressWarnings("java:S2093")
  private void losesNothing(final Kind kind, final AfterCommitState mode, final int records,
      final BiConsumer<RemovalStore, NodeTrx> change) throws IOException {
    StorageEpochTestSupport.setPlainTransactionBound(16);
    final Path recorded = directory.resolve("recorded");
    final PowerLossRecorder recorder = new PowerLossRecorder();
    final Content before;
    final Content after;
    PowerLossRecordingStorage.install(recorded, recorder);
    try {
      RemovalStore.create(recorded, kind, records);
      recorder.mark("import", 1);
      try (final RemovalStore store = RemovalStore.open(recorded, kind); final NodeTrx wtx = store.begin(mode)) {
        before = store.content(1);
        change.accept(store, wtx);
        assertTrue(StorageEpochTestSupport.rotatedEpochs(wtx) > 0, "pages left the memory during the change");
        wtx.commit();
        recorder.mark("change", 2);
        after = store.content(2);
      }
    } finally {
      PowerLossRecordingStorage.uninstall();
    }

    final List<Op> ops = recorder.snapshotOps();
    final List<Milestone> milestones = recorder.snapshotMilestones();
    final Random random = new Random(kind.hashCode());
    final Set<Integer> found = new HashSet<>();
    for (final long instant : instants(milestones.getFirst().lastSeqInclusive() + 1, ops.size(), random)) {
      for (final CrashCandidate crash : crashes(ops, instant, random)) {
        found.add(verify(recorded, kind, ops, milestones, crash, before, after, change));
      }
    }
    assertEquals(Set.of(1, 2), found, "crashes on both sides of the commit");
  }

  /** The first and the last instant, and some between them. */
  private static Set<Long> instants(final long first, final long end, final Random random) {
    final Set<Long> instants = new TreeSet<>();
    instants.add(first);
    instants.add(end - 1);
    if (end - first <= INSTANTS) {
      for (long instant = first; instant < end; instant++) {
        instants.add(instant);
      }
    } else {
      while (instants.size() < INSTANTS) {
        instants.add(random.nextLong(first, end));
      }
    }
    return instants;
  }

  /** Of the writes no sync covers yet none, all, or any half reached the disk. */
  private static List<CrashCandidate> crashes(final List<Op> ops, final long instant, final Random random) {
    final Set<Long> all = new HashSet<>();
    final Set<Long> some = new HashSet<>();
    for (final Op op : PowerLossSimulationTest.inFlightOps(ops, instant)) {
      all.add(op.seq);
      if (random.nextBoolean()) {
        some.add(op.seq);
      }
    }
    final List<CrashCandidate> crashes = new ArrayList<>();
    crashes.add(new CrashCandidate(instant, Set.of(), Map.of(), instant + ": none"));
    if (!all.isEmpty()) {
      crashes.add(new CrashCandidate(instant, all, Map.of(), instant + ": all"));
      crashes.add(new CrashCandidate(instant, some, Map.of(), instant + ": some"));
    }
    return crashes;
  }

  private int verify(final Path recorded, final Kind kind, final List<Op> ops, final List<Milestone> milestones,
      final CrashCandidate crash, final Content before, final Content after,
      final BiConsumer<RemovalStore, NodeTrx> change) throws IOException {
    final int least = PowerLossSimulationTest.effectiveAckedMilestone(milestones, ops, crash).acknowledgedRevision();
    final Path state = directory.resolve("state");
    PowerLossSimulationTest.writeStateDir(recorded, state, bytes(ops, TargetFile.DATA, crash),
        bytes(ops, TargetFile.REVISIONS, crash), least < 2);
    final Path spill = PowerLossSimulationTest.dataFilePath(state).resolveSibling("sirix.spill");
    Files.write(spill, new byte[100_000]);
    try (final RemovalStore store = RemovalStore.open(state, kind)) {
      final int newest = store.newestRevision();
      assertTrue(newest >= least && newest <= 2, "opened at " + newest + ", acknowledged " + least);
      assertEquals(before, store.content(1), "the revision before");
      if (newest == 1) {
        try (final NodeTrx wtx = store.begin(AfterCommitState.KEEP_OPEN)) {
          change.accept(store, wtx);
          wtx.commit();
        }
      }
      assertEquals(after, store.content(2), "the revision of the change");
      return newest;
    } catch (final RuntimeException | AssertionError failure) {
      throw new AssertionError(kind + ", power loss at " + crash.label() + " of " + ops.size(), failure);
    } finally {
      Databases.clearGlobalCaches();
      PowerLossSimulationTest.dropPerPathRegistryEntries(state);
      PowerLossSimulationTest.deleteRecursive(state);
    }
  }

  private static byte[] bytes(final List<Op> ops, final TargetFile file, final CrashCandidate crash) {
    return CrashStateMaterializer.materialize(ops, file, crash.crashSeq(), crash.appliedInFlight(), crash.torn());
  }
}
