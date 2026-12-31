package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.OpKind;
import io.sirix.crash.PowerLossRecorder.TargetFile;
import io.sirix.crash.PowerLossRecorder.WriteDurability;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static io.sirix.crash.PowerLossRecorder.TargetFile.DATA;
import static io.sirix.crash.PowerLossRecorder.TargetFile.REVISIONS;
import static io.sirix.crash.PowerLossSimulationTest.RESOURCE;
import static io.sirix.crash.PowerLossSimulationTest.dataFilePath;
import static io.sirix.crash.PowerLossSimulationTest.revisionsFilePath;
import static io.sirix.crash.PowerLossSimulationTest.serializeRevision;
import static io.sirix.crash.PowerLossSimulationTest.writeStateDir;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An explicit truncation that is interrupted, and what follows it (TXN-404, TXN-604).
 *
 * <p>
 * The counterexamples come from {@code docs/model-checking/commit/Commit.tla}. Each test states the
 * requirement and fails on the present code; set {@code SIRIX_OPEN_FAULTS=true} to run them.
 */
@EnabledIfEnvironmentVariable(named = "SIRIX_OPEN_FAULTS", matches = "true",
    disabledReason = "open faults, see docs/model-checking/README.md")
final class InterruptedTruncationFrontierTest {

  private static final int NEWEST = 3;

  private static final int TARGET = 1;

  /**
   * The process ends after a truncation wrote both beacons and before it forced them. The next
   * process finds the target, starts a commit on top of it, and the power fails before the first
   * force of that commit. The pages of the commit lie where the removed revisions were, and the
   * beacons on the device still name the newest of those.
   */
  @Test
  @Verifies("TXN-604")
  void aCommitAfterAKilledTruncationKeepsTheFrontierReadable(@TempDir final Path root) throws IOException {
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final List<String> contents = contents(store, NEWEST);

    final List<Op> truncation = recordTruncation(store, sequence);
    final Op primary = last(truncation, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final List<Op> untilKill = until(truncation, primary.seq);
    // A killed process loses nothing that it wrote.
    final Path killed = root.resolve("killed");
    crash(store, killed, untilKill, all(untilKill), Map.of());
    assertEquals(contents.subList(0, TARGET), contents(killed, TARGET), "the next process finds the target");

    // Without the two operations that seed the files: what the killed process wrote is still not
    // forced.
    final List<Op> recorded = recordCommit(killed, sequence);
    assertArrayEquals(CrashStateMaterializer.materialize(untilKill, DATA, primary.seq, all(untilKill), Map.of()),
        recorded.getFirst().bytes, "the commit starts from the bytes that the kill left");
    final List<Op> commit = recorded.subList(2, recorded.size());
    final Op firstForce =
        commit.stream().filter(op -> op.kind == OpKind.FORCE && op.file == DATA).findFirst().orElseThrow();
    final List<Op> device = new ArrayList<>(untilKill);
    device.addAll(until(commit, firstForce.seq - 1));
    // The device stored the pages of the commit and none of the beacons.
    final Set<Long> stored = new HashSet<>();
    for (final Op op : device) {
      if (op.file == DATA && op.kind == OpKind.WRITE && op.offset >= IOStorage.DATA_REGION_START) {
        stored.add(op.seq);
      }
    }
    final Path afterPowerLoss = root.resolve("after-power-loss");
    crash(killed, afterPowerLoss, device, stored, Map.of());
    assertHoldsOneOfTheTwoHistories(afterPowerLoss, contents);
  }

  /**
   * A power failure tears the primary beacon of a commit, and the marker is lost with it. The
   * secondary is then the only beacon. A truncation writes it first, and a second power failure tears
   * that write.
   */
  @Test
  @Verifies("TXN-604")
  void aTruncationKeepsAWholeBeacon(@TempDir final Path root) throws IOException {
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final List<Op> commit = recordCommit(store, sequence);
    final List<String> contents = contents(store, NEWEST + 1);
    final Op primary = last(commit, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final Op secondary = last(commit, OpKind.WRITE, DATA, IOStorage.SECONDARY_BEACON_OFFSET);
    final Path first = root.resolve("first");
    crash(store, first, until(commit, primary.seq), Set.of(secondary.seq), Map.of(primary.seq, tornLength(primary)));
    assertEquals(contents, contents(first, NEWEST + 1), "the secondary beacon holds the frontier");

    final List<Op> truncation = recordTruncation(first, sequence);
    final Op rewritten = last(truncation, OpKind.WRITE, DATA, IOStorage.SECONDARY_BEACON_OFFSET);
    final Path second = root.resolve("second");
    crash(first, second, until(truncation, rewritten.seq), Set.of(), Map.of(rewritten.seq, tornLength(rewritten)));
    assertHoldsOneOfTheTwoHistories(second, contents);
  }

  /**
   * The same with one torn write. Only the primary beacon of a commit reached the device, so the
   * secondary names the revision before. A truncation tears the primary: the store may then hold the
   * whole history or the truncated one, and no third.
   */
  @Test
  @Verifies("TXN-404")
  void aTornTruncationLeavesNoThirdHistory(@TempDir final Path root) throws IOException {
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final List<Op> commit = recordCommit(store, sequence);
    final List<String> contents = contents(store, NEWEST + 1);
    final Op primary = last(commit, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final Path first = root.resolve("first");
    crash(store, first, until(commit, primary.seq), Set.of(primary.seq), Map.of());
    assertEquals(contents, contents(first, NEWEST + 1), "the primary beacon holds the frontier");

    final List<Op> truncation = recordTruncation(first, sequence);
    final Op rewritten = last(truncation, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final Path second = root.resolve("second");
    crash(first, second, until(truncation, rewritten.seq), Set.of(), Map.of(rewritten.seq, tornLength(rewritten)));
    assertHoldsOneOfTheTwoHistories(second, contents);
  }

  private static void assertHoldsOneOfTheTwoHistories(final Path store, final List<String> contents) {
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int frontier = session.getMostRecentRevisionNumber();
      assertTrue(frontier == TARGET || frontier == contents.size(), "the store holds revision " + frontier
          + ", neither the target " + TARGET + " nor the newest " + contents.size());
      assertEquals(contents.subList(0, frontier), contents(session, frontier));
    }
  }

  /** The new payload under the old checksum: a prefix that ends between the two. */
  private static int tornLength(final Op beacon) {
    return Integer.BYTES + ByteBuffer.wrap(beacon.bytes).order(ByteOrder.LITTLE_ENDIAN).getInt();
  }

  private static Op last(final List<Op> ops, final OpKind kind, final TargetFile file, final long offset) {
    return ops.reversed()
              .stream()
              .filter(op -> op.kind == kind && op.file == file && op.offset == offset)
              .findFirst()
              .orElseThrow();
  }

  private static List<Op> until(final List<Op> ops, final long lastSequence) {
    return ops.stream().filter(op -> op.seq <= lastSequence).toList();
  }

  private static Set<Long> all(final List<Op> ops) {
    final Set<Long> applied = new HashSet<>();
    for (final Op op : ops) {
      applied.add(op.seq);
    }
    return applied;
  }

  private static void crash(final Path template, final Path destination, final List<Op> ops, final Set<Long> applied,
      final Map<Long, Integer> torn) throws IOException {
    final long instant = ops.getLast().seq;
    writeStateDir(template, destination, CrashStateMaterializer.materialize(ops, DATA, instant, applied, torn),
        CrashStateMaterializer.materialize(ops, REVISIONS, instant, applied, torn), false);
  }

  private static Path createStore(final Path root) throws IOException {
    final Path store = root.toRealPath().resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final var database = Databases.openJsonDatabase(store)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).storeDiffs(false).build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        writer.commit();
        for (int revision = 2; revision <= NEWEST; revision++) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.insertNumberValueAsFirstChild(revision);
          writer.commit();
        }
      }
    }
    return store;
  }

  private static List<String> contents(final Path store, final int newest) {
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      assertEquals(newest, session.getMostRecentRevisionNumber());
      return contents(session, newest);
    }
  }

  private static List<String> contents(final JsonResourceSession session, final int newest) {
    final List<String> contents = new ArrayList<>(newest);
    for (int revision = 1; revision <= newest; revision++) {
      contents.add(serializeRevision(session, revision));
    }
    return contents;
  }

  private static List<Op> recordTruncation(final Path store, final AtomicLong sequence) throws IOException {
    return record(store, sequence, session -> {
      try (final var writer = session.beginStorageEngineWriter()) {
        writer.truncateTo(TARGET);
      }
    });
  }

  private static List<Op> recordCommit(final Path store, final AtomicLong sequence) throws IOException {
    return record(store, sequence, session -> {
      try (final var writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertNumberValueAsFirstChild(100);
        writer.commit();
      }
    });
  }

  private interface Work {
    void run(JsonResourceSession session);
  }

  /** Runs one operation; the operations start with the bytes that both files held before it. */
  private static List<Op> record(final Path store, final AtomicLong sequence, final Work work) throws IOException {
    Databases.clearGlobalCaches();
    final PowerLossRecorder recorder = new PowerLossRecorder(sequence);
    recorder.recordWrite(DATA, 0, Files.readAllBytes(dataFilePath(store)), WriteDurability.SYNC);
    recorder.recordWrite(REVISIONS, 0, Files.readAllBytes(revisionsFilePath(store)), WriteDurability.SYNC);
    PowerLossRecordingStorage.install(store, recorder);
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      work.run(session);
      return recorder.snapshotOps();
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
  }
}
