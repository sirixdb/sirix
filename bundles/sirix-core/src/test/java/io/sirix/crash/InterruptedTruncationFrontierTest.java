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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static io.sirix.crash.PowerLossRecorder.TargetFile.DATA;
import static io.sirix.crash.PowerLossRecorder.TargetFile.REVISIONS;
import static io.sirix.crash.PowerLossSimulationTest.RESOURCE;
import static io.sirix.crash.PowerLossSimulationTest.commitMarkerPath;
import static io.sirix.crash.PowerLossSimulationTest.dataFilePath;
import static io.sirix.crash.PowerLossSimulationTest.deleteRecursive;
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
 * The histories come from {@code docs/model-checking/commit/Commit.tla}.
 */
@Isolated("sets the commit profile of the process")
final class InterruptedTruncationFrontierTest {

  private static final int NEWEST = 3;

  private static final int TARGET = 1;

  private static final String PREALLOCATED = "sirix.commit.preallocated";

  /** The operations after which the recovery marker of the store existed. */
  private final Set<Long> markedAt = new HashSet<>();

  private final @Nullable String configuredProfile = System.getProperty(PREALLOCATED);

  @AfterEach
  void restoreProfile() {
    if (configuredProfile == null) {
      System.clearProperty(PREALLOCATED);
    } else {
      System.setProperty(PREALLOCATED, configuredProfile);
    }
  }

  /**
   * The process ends after a truncation wrote both beacons and before it forced them. The next
   * process finds the target and commits on top of it, and the power fails before one of its forces.
   * The pages of the commit lie where the removed revisions were, and the beacons on the device may
   * still name the newest of those.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("TXN-604")
  void aCommitAfterAKilledTruncationKeepsTheFrontierReadable(final boolean preallocated, @TempDir final Path root)
      throws IOException {
    System.setProperty(PREALLOCATED, Boolean.toString(preallocated));
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final List<String> contents = contents(store, NEWEST);

    final List<Op> truncation = recordTruncation(store, sequence);
    final Op primary = last(truncation, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final List<Op> untilKill = until(truncation, primary.seq);
    // A killed process loses nothing that it wrote, the recovery marker included.
    final Path killed = root.resolve("killed");
    crash(store, killed, untilKill, all(untilKill), Map.of(), markedAt.contains(primary.seq));
    assertEquals(contents.subList(0, TARGET), contents(killed, TARGET), "the next process finds the target");

    // Without the two operations that seed the files: what the killed process wrote is still not
    // forced.
    final List<Op> recorded = recordCommit(killed, sequence);
    assertArrayEquals(CrashStateMaterializer.materialize(untilKill, DATA, primary.seq, all(untilKill), Map.of()),
        recorded.getFirst().bytes, "the commit starts from the bytes that the kill left");
    final List<Op> commit = recorded.subList(2, recorded.size());
    final List<String> committed = new ArrayList<>(contents.subList(0, TARGET));
    committed.add(contents(killed, TARGET + 1).getLast());

    int failures = 0;
    for (final Op force : commit) {
      if (force.kind != OpKind.FORCE) {
        continue;
      }
      final List<Op> device = new ArrayList<>(untilKill);
      device.addAll(until(commit, force.seq - 1));
      // Of what was not forced, the device stored the pages and none of the beacons.
      final Set<Long> stored = new HashSet<>();
      for (final Op op : device) {
        if (op.file == DATA && op.kind == OpKind.WRITE && op.offset >= IOStorage.DATA_REGION_START) {
          stored.add(op.seq);
        }
      }
      final Path afterPowerLoss = root.resolve("after-power-loss-" + ++failures);
      crash(killed, afterPowerLoss, device, stored, Map.of(), false);
      assertHoldsOneOf(afterPowerLoss, List.of(contents, contents.subList(0, TARGET), committed), "before " + force);
    }
    assertTrue(failures > 1, "the commit forces its pages and its beacons");
  }

  /**
   * A power failure tears the primary beacon of a commit, and the marker is lost with it. The
   * secondary is then the only beacon. A truncation writes it first, and a second power failure tears
   * that write.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("TXN-604")
  void aTruncationKeepsAWholeBeacon(final boolean preallocated, @TempDir final Path root) throws IOException {
    System.setProperty(PREALLOCATED, Boolean.toString(preallocated));
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final List<Op> commit = recordCommit(store, sequence);
    final List<String> contents = contents(store, NEWEST + 1);
    final Op primary = last(commit, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final Op secondary = last(commit, OpKind.WRITE, DATA, IOStorage.SECONDARY_BEACON_OFFSET);
    final Path first = root.resolve("first");
    crash(store, first, until(commit, primary.seq), Set.of(secondary.seq), Map.of(primary.seq, tornLength(primary)),
        false);
    assertEquals(contents, contents(first, NEWEST + 1), "the secondary beacon holds the frontier");

    final List<Op> truncation = recordTruncation(first, sequence);
    final Op rewritten = last(truncation, OpKind.WRITE, DATA, IOStorage.SECONDARY_BEACON_OFFSET);
    final Path second = root.resolve("second");
    crash(first, second, until(truncation, rewritten.seq), Set.of(), Map.of(rewritten.seq, tornLength(rewritten)),
        false);
    assertHoldsOneOf(second, List.of(contents, contents.subList(0, TARGET)), "after the torn beacon");
  }

  /**
   * The same with one torn write. Only the primary beacon of a commit reached the device, so the
   * secondary names the revision before. A truncation tears the primary: the store may then hold the
   * whole history or the truncated one, and no third.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("TXN-404")
  void aTornTruncationLeavesNoThirdHistory(final boolean preallocated, @TempDir final Path root) throws IOException {
    System.setProperty(PREALLOCATED, Boolean.toString(preallocated));
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final List<Op> commit = recordCommit(store, sequence);
    final List<String> contents = contents(store, NEWEST + 1);
    final Op primary = last(commit, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final Path first = root.resolve("first");
    crash(store, first, until(commit, primary.seq), Set.of(primary.seq), Map.of(), false);
    assertEquals(contents, contents(first, NEWEST + 1), "the primary beacon holds the frontier");

    final List<Op> truncation = recordTruncation(first, sequence);
    final Op rewritten = last(truncation, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final Path second = root.resolve("second");
    crash(first, second, until(truncation, rewritten.seq), Set.of(), Map.of(rewritten.seq, tornLength(rewritten)),
        false);
    assertHoldsOneOf(second, List.of(contents, contents.subList(0, TARGET)), "after the torn beacon");
  }

  /**
   * The commit that follows such a power failure: it too must not overwrite the only whole beacon
   * first.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @Verifies("TXN-604")
  void aCommitKeepsAWholeBeacon(final boolean preallocated, @TempDir final Path root) throws IOException {
    System.setProperty(PREALLOCATED, Boolean.toString(preallocated));
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final Path first = root.resolve("first");
    final List<String> contents = afterPowerFailureInACommit(store, first, Beacons.TORN_PRIMARY, sequence);

    final List<Op> commit = recordCommit(first, sequence);
    final List<String> committed = contents(first, NEWEST + 2);
    final Op rewritten = last(commit, OpKind.WRITE, DATA, IOStorage.SECONDARY_BEACON_OFFSET);
    final Path second = root.resolve("second");
    crash(first, second, until(commit, rewritten.seq), Set.of(), Map.of(rewritten.seq, tornLength(rewritten)), false);
    assertHoldsOneOf(second, List.of(contents, committed), "after the torn beacon");
  }

  /** What a power failure in the commit before left of the two beacons. */
  private enum Beacons {
    WHOLE, TORN_PRIMARY, OLD_SECONDARY
  }

  /**
   * A truncation and a commit after it, and the power fails at each of their operations. Of the
   * writes that no barrier covered, the device holds any beacons, one of them possibly torn, and
   * either all other writes or none. What the caller was told is there, nothing else is, and the
   * store takes the next commit.
   */
  @ParameterizedTest
  @CsvSource({"true, WHOLE", "true, TORN_PRIMARY", "true, OLD_SECONDARY", "false, WHOLE", "false, TORN_PRIMARY",
      "false, OLD_SECONDARY"})
  @Verifies("TXN-404")
  void everyPowerFailureLeavesOneHistory(final boolean preallocated, final Beacons beacons, @TempDir final Path root)
      throws IOException {
    System.setProperty(PREALLOCATED, Boolean.toString(preallocated));
    final AtomicLong sequence = new AtomicLong();
    final Path store = createStore(root);
    final Path start = root.resolve("start");
    final List<String> whole = afterPowerFailureInACommit(store, start, beacons, sequence);
    final List<String> target = whole.subList(0, TARGET);

    final long[] returned = new long[1];
    final List<Op> ops = record(start, sequence, session -> {
      truncate(session);
      returned[0] = sequence.get() - 1;
      commit(session);
    });
    final List<String> committed = contents(start, TARGET + 1);
    assertEquals(target, committed.subList(0, TARGET));

    final Set<Integer> seen = new HashSet<>();
    final Set<Integer> seenBeacons = new HashSet<>();
    int states = 0;
    for (int index = 2; index < ops.size(); index++) {
      final Op instant = ops.get(index);
      final List<List<String>> allowed = instant.seq < returned[0]
          ? List.of(whole, target)
          : index < ops.size() - 1
              ? List.of(target, committed)
              : List.of(committed);
      final List<Op> issued = ops.subList(0, index + 1);
      for (final Loss loss : losses(issued)) {
        for (final boolean marked : markers(instant.seq)) {
          final byte[] data = CrashStateMaterializer.materialize(issued, DATA, instant.seq, loss.stored(), loss.torn());
          final byte[] revisions =
              CrashStateMaterializer.materialize(issued, REVISIONS, instant.seq, loss.stored(), loss.torn());
          final int image = 31 * (31 * Arrays.hashCode(data) + Arrays.hashCode(revisions)) + Boolean.hashCode(marked);
          if (!seen.add(31 * image + allowed.hashCode())) {
            continue;
          }
          final Path state = root.resolve("state-" + ++states);
          writeStateDir(start, state, data, revisions, marked);
          final String when = "at " + instant + " with " + loss + (marked
              ? " and the marker"
              : "");
          final List<String> held = new ArrayList<>(assertHoldsOneOf(state, allowed, when));
          // What the next commit makes of the beacons does not depend on the pages behind them.
          final int entry =
              31 * Arrays.hashCode(Arrays.copyOf(data, (int) IOStorage.DATA_REGION_START)) + Boolean.hashCode(marked);
          assertTheNextCommit(state, held, sequence, seenBeacons.add(entry), when);
        }
      }
    }
    assertTrue(states > 10 && seenBeacons.size() > 3, () -> "only " + seen.size() + " states");
  }

  /** The next commit, and with {@code cutShort} a second power failure before each barrier of it. */
  private void assertTheNextCommit(final Path store, final List<String> held, final AtomicLong sequence,
      final boolean cutShort, final String when) throws IOException {
    int cuts = 0;
    final List<Op> commit = recordCommit(store, sequence);
    final List<String> committed = contents(store, held.size() + 1);
    assertEquals(held, committed.subList(0, held.size()), "after the next commit, " + when);
    for (int index = 2; cutShort && index < commit.size(); index++) {
      final Op instant = commit.get(index);
      final boolean writeThroughBeacon = instant.durability != WriteDurability.NONE;
      if (instant.kind != OpKind.WRITE || instant.file != DATA
          || !writeThroughBeacon && commit.get(index + 1).kind != OpKind.FORCE) {
        continue;
      }
      final List<Op> issued = commit.subList(0, index + 1);
      for (final Loss loss : losses(issued)) {
        // A name of its own: the process keeps state for each path.
        final Path cut = store.resolveSibling(store.getFileName() + "-cut-" + ++cuts);
        crash(store, cut, issued, loss.stored(), loss.torn(), false);
        assertHoldsOneOf(cut, List.of(held, committed), when + ", then at " + instant + " with " + loss);
        deleteRecursive(cut);
      }
    }
  }

  /** The unforced writes that reached the device, whole or as a prefix. */
  private record Loss(Set<Long> stored, Map<Long, Integer> torn) {
  }

  private static List<Loss> losses(final List<Op> issued) {
    final List<Op> beacons = new ArrayList<>();
    final Set<Long> others = new HashSet<>();
    final long instant = issued.getLast().seq;
    for (final Op op : issued) {
      if (op.kind == OpKind.FORCE) {
        if (op.file == DATA) {
          beacons.clear();
        }
      } else if (op.kind == OpKind.WRITE && op.file == DATA && op.offset < IOStorage.DATA_REGION_START
          && op.bytes.length <= IOStorage.BEACON_SLOT_BYTES) {
        if (op.durability == WriteDurability.NONE || op.seq == instant) {
          beacons.add(op);
        }
      } else {
        others.add(op.seq);
      }
    }
    final List<Loss> losses = new ArrayList<>();
    for (int subset = 0; subset < 1 << beacons.size(); subset++) {
      final Set<Long> stored = new HashSet<>();
      for (int beacon = 0; beacon < beacons.size(); beacon++) {
        if ((subset & 1 << beacon) != 0) {
          stored.add(beacons.get(beacon).seq);
        }
      }
      addWithAndWithout(losses, stored, others, Map.of());
      for (final Op beacon : beacons) {
        if (!stored.contains(beacon.seq)) {
          addWithAndWithout(losses, stored, others, new HashMap<>(Map.of(beacon.seq, tornLength(beacon))));
        }
      }
    }
    return losses;
  }

  private static void addWithAndWithout(final List<Loss> losses, final Set<Long> stored, final Set<Long> others,
      final Map<Long, Integer> torn) {
    losses.add(new Loss(stored, torn));
    final Set<Long> all = new HashSet<>(stored);
    all.addAll(others);
    losses.add(new Loss(all, torn));
  }

  /** No barrier covers the directory entry of the marker, so a power failure may take it away. */
  private boolean[] markers(final long instant) {
    return markedAt.contains(instant)
        ? new boolean[] {true, false}
        : new boolean[] {false};
  }

  /** @return the contents of the revisions the store {@code first} holds */
  private List<String> afterPowerFailureInACommit(final Path store, final Path first, final Beacons beacons,
      final AtomicLong sequence) throws IOException {
    final List<Op> commit = recordCommit(store, sequence);
    final List<String> contents = contents(store, NEWEST + 1);
    final Op primary = last(commit, OpKind.WRITE, DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    final Op secondary = last(commit, OpKind.WRITE, DATA, IOStorage.SECONDARY_BEACON_OFFSET);
    final List<Op> issued = until(commit, primary.seq);
    switch (beacons) {
      case WHOLE -> crash(store, first, issued, Set.of(primary.seq, secondary.seq), Map.of(), false);
      case TORN_PRIMARY ->
        crash(store, first, issued, Set.of(secondary.seq), Map.of(primary.seq, tornLength(primary)), false);
      case OLD_SECONDARY -> crash(store, first, issued.stream().filter(op -> op.seq != secondary.seq).toList(),
          Set.of(primary.seq), Map.of(), false);
    }
    assertEquals(contents, contents(first, NEWEST + 1), "a whole beacon holds the frontier");
    return contents;
  }

  private static List<String> assertHoldsOneOf(final Path store, final List<List<String>> histories,
      final String when) {
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int frontier = session.getMostRecentRevisionNumber();
      final List<String> expected =
          histories.stream()
                   .filter(history -> history.size() == frontier)
                   .findFirst()
                   .orElseThrow(
                       () -> new AssertionError(when + ": the store holds " + frontier + " revisions, no history"));
      assertEquals(expected, contents(session, frontier), when);
      return expected;
    } catch (final RuntimeException refused) {
      throw new AssertionError(when + ": the store does not open", refused);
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
      final Map<Long, Integer> torn, final boolean marked) throws IOException {
    final long instant = ops.getLast().seq;
    writeStateDir(template, destination, CrashStateMaterializer.materialize(ops, DATA, instant, applied, torn),
        CrashStateMaterializer.materialize(ops, REVISIONS, instant, applied, torn), marked);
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

  private List<Op> recordTruncation(final Path store, final AtomicLong sequence) throws IOException {
    return record(store, sequence, InterruptedTruncationFrontierTest::truncate);
  }

  private List<Op> recordCommit(final Path store, final AtomicLong sequence) throws IOException {
    return record(store, sequence, InterruptedTruncationFrontierTest::commit);
  }

  private static void truncate(final JsonResourceSession session) {
    try (final var writer = session.beginStorageEngineWriter()) {
      writer.truncateTo(TARGET);
    }
  }

  private static void commit(final JsonResourceSession session) {
    try (final var writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertNumberValueAsFirstChild(100);
      writer.commit();
    }
  }

  private interface Work {
    void run(JsonResourceSession session);
  }

  /** Runs one operation; the operations start with the bytes that both files held before it. */
  private List<Op> record(final Path store, final AtomicLong sequence, final Work work) throws IOException {
    Databases.clearGlobalCaches();
    final PowerLossRecorder recorder = new PowerLossRecorder(sequence);
    recorder.recordWrite(DATA, 0, Files.readAllBytes(dataFilePath(store)), WriteDurability.SYNC);
    recorder.recordWrite(REVISIONS, 0, Files.readAllBytes(revisionsFilePath(store)), WriteDurability.SYNC);
    final Path marker = commitMarkerPath(store);
    recorder.setOpListener(op -> {
      if (Files.exists(marker)) {
        markedAt.add(op.seq);
      }
    });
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
