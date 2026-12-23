package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.TargetFile;
import io.sirix.crash.PowerLossRecorder.WriteDurability;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.utils.CommitTimestamps;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static io.sirix.crash.PowerLossRecorder.OpKind.FORCE;
import static io.sirix.crash.PowerLossRecorder.OpKind.WRITE;
import static io.sirix.crash.PowerLossRecorder.TargetFile.DATA;
import static io.sirix.crash.PowerLossRecorder.TargetFile.REVISIONS;
import static io.sirix.crash.PowerLossSimulationTest.RESOURCE;
import static io.sirix.crash.PowerLossSimulationTest.dataFilePath;
import static io.sirix.crash.PowerLossSimulationTest.revisionsFilePath;
import static io.sirix.crash.PowerLossSimulationTest.serializeRevision;
import static io.sirix.crash.PowerLossSimulationTest.writeStateDir;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-106, TXN-604. Replay the second attempt against the actual first crash image. */
final class TwoCrashRecoveryTest {
  private static final int RECORD = IOStorage.REVISIONS_FILE_RECORD_SIZE;
  private static final String LAZY = "sirix.commit.lazyRevisionRecord";
  private static final String BUFFERED = "sirix.commit.bufferedBeacons";

  @Test
  void acknowledgedRetrySurvivesValidOldRecord(@TempDir final Path root) throws IOException {
    retry(root, RECORD, false, true);
  }

  @Test
  void retryBeforeBeaconBarrierSurvivesValidOldRecord(@TempDir final Path root) throws IOException {
    retry(root, RECORD, false, false);
  }

  @Test
  void invalidOldRecordAllowsRingRecovery(@TempDir final Path root) throws IOException {
    retry(root, RECORD / 2, false, true);
  }

  @Test
  void survivingMarkerTrimsOldRecord(@TempDir final Path root) throws IOException {
    retry(root, RECORD, true, true);
  }

  @Test
  void acceptedFrontierSurvivesTornPrimary(@TempDir final Path root) throws IOException {
    fallback(root, false, false);
  }

  @Test
  void survivingMarkerRestoresFallback(@TempDir final Path root) throws IOException {
    fallback(root, true, false);
  }

  @Test
  void orderedWritesProtectBothHistories(@TempDir final Path root) throws IOException {
    final String lazy = System.setProperty(LAZY, "false");
    final String buffered = System.setProperty(BUFFERED, "false");
    try {
      retry(root.resolve("retry"), RECORD, false, true);
      fallback(root.resolve("fallback"), false, true);
    } finally {
      restore(LAZY, lazy);
      restore(BUFFERED, buffered);
    }
  }

  private static void restore(final String key, final String old) {
    if (old == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, old);
    }
  }

  /**
   * Random crash images of an attempt and of the next one: each write issued after the last force of
   * its file is lost, applied or torn. Every acknowledged revision stays readable and the frontier
   * accepted after the first crash never recedes.
   */
  @Property(tries = 40)
  void crashesAcrossAttemptsKeepHistoryAndFrontier(@ForAll @IntRange(min = 0, max = 1000) final int firstCut,
      @ForAll final long firstSeed, @ForAll final boolean firstMarker,
      @ForAll @IntRange(min = 0, max = 1000) final int secondCut, @ForAll final long secondSeed,
      @ForAll final boolean secondMarker) throws IOException {
    final Path root = Files.createTempDirectory("sirix-two-crash-");
    boolean verified = false;
    try {
      final Path initial = createBase(root);
      final Attempt a = record(initial, 1, 2);
      final boolean firstAcknowledged = a.crashAt(root.resolve("probe"), firstCut, firstSeed, firstMarker);
      a.crashAt(root.resolve("first"), firstCut, firstSeed, firstMarker);
      final int accepted = recoveredFrontier(root.resolve("probe"), firstAcknowledged
          ? 2
          : 1, 2);
      checkCold(root.resolve("probe"), Arrays.copyOf(new int[] {1, 2}, accepted));
      final int[] next = accepted == 2
          ? new int[] {1, 2, 3}
          : new int[] {1, 3};
      final Attempt b = record(root.resolve("first"), next);
      final Path second = root.resolve("second");
      final boolean secondAcknowledged = b.crashAt(second, secondCut, secondSeed, secondMarker);
      final int recovered = recoveredFrontier(second, secondAcknowledged
          ? accepted + 1
          : accepted, accepted + 1);
      checkRecovery(second, Arrays.copyOf(next, recovered));
      verified = true;
    } finally {
      if (verified) {
        PowerLossSimulationTest.deleteRecursive(root);
      } else {
        System.err.println("kept the failing two-crash image at " + root);
      }
    }
  }

  private static int recoveredFrontier(final Path path, final int min, final int max) {
    Databases.clearGlobalCaches();
    try (final var db = Databases.openJsonDatabase(path); final var session = db.beginResourceSession(RESOURCE)) {
      final int frontier = session.getMostRecentRevisionNumber();
      assertTrue(frontier >= min && frontier <= max, "frontier " + frontier + " outside [" + min + ", " + max + "]");
      return frontier;
    }
  }

  private static void retry(final Path root, final int prefix, final boolean marker, final boolean acknowledged)
      throws IOException {
    final Path initial = createBase(root);
    final Path first = root.resolve("first");
    final Path second = root.resolve("second");
    // A stages revision 2 before its pages are forced. Only its directory record reaches disk.
    final Attempt a = record(initial, 1, 2);
    final Op staged = a.write(REVISIONS, IOStorage.revisionsFileOffset(2));
    // Recovery must run inside the next recording, or a lost trim could never be observed.
    a.crash(root.resolve("probe"), staged.seq, Set.of(), Map.of(staged.seq, prefix), marker);
    checkCold(root.resolve("probe"), 1);
    a.crash(first, staged.seq, Set.of(), Map.of(staged.seq, prefix), marker);
    // B reuses 2 with different bytes and time. Lose every unforced directory change, even a trim.
    final Attempt b = record(first, 1, 3);
    if (Boolean.parseBoolean(System.getProperty(LAZY, "true"))) {
      // Lazy records cost no revisions round trip unless a valid record would otherwise survive.
      final long reused = b.write(REVISIONS, IOStorage.revisionsFileOffset(2)).seq;
      final long forces =
          b.ops.stream().filter(op -> op.seq > reused && op.file == REVISIONS && op.kind == FORCE).count();
      assertEquals(prefix == RECORD && !marker
          ? 1
          : 0, forces);
    }
    final Op primary = b.write(DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    b.crash(second, acknowledged
        ? b.ops.size()
        : primary.seq, Set.of(primary.seq), Map.of(), false);
    checkRecovery(second, 1, 3);
  }

  private static void fallback(final Path root, final boolean marker, final boolean ordered) throws IOException {
    final Path initial = createBase(root);
    final Path first = root.resolve("first");
    final Path second = root.resolve("second");
    // Only the primary advances, unless DSYNC already made the secondary durable.
    final Attempt a = record(initial, 1, 2);
    final Op primary = a.write(DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    a.crash(root.resolve("probe"), primary.seq, Set.of(primary.seq), Map.of(), marker);
    checkCold(root.resolve("probe"), 1, 2);
    a.crash(first, primary.seq, Set.of(primary.seq), Map.of(), marker);
    final Attempt b = record(first, 1, 2, 3);
    final Op next = b.write(DATA, IOStorage.PRIMARY_BEACON_OFFSET);
    // New payload, old checksum. A sector-sized prefix would actually leave the beacon intact.
    final int cut = Integer.BYTES + ByteBuffer.wrap(next.bytes).order(ByteOrder.LITTLE_ENDIAN).getInt();
    assertTrue(cut + Long.BYTES <= next.bytes.length);
    b.crash(second, next.seq, Set.of(), Map.of(next.seq, cut), false);
    if (ordered) {
      checkRecovery(second, 1, 2, 3);
    } else {
      checkRecovery(second, 1, 2);
    }
  }

  private record Attempt(Path path, List<Op> ops) {
    Op write(final TargetFile file, final long offset) {
      // A recovery repair can write the same slot before the commit.
      return ops.reversed()
                .stream()
                .filter(op -> op.file == file && op.kind == WRITE && op.offset == offset)
                .findFirst()
                .orElseThrow();
    }

    /** Crashes at a point scaled from {@code cut}; the last point is after the acknowledgement. */
    boolean crashAt(final Path destination, final int cut, final long seed, final boolean marker) throws IOException {
      // The first two ops seed the files with the previous image and are durable.
      final long first = ops.getFirst().seq + 2;
      final long positions = ops.getLast().seq - first + 2;
      final long boundary = first + Math.min(positions - 1, cut * positions / 1001);
      final boolean acknowledged = boundary > ops.getLast().seq;
      final Random random = new Random(seed);
      final Set<Long> retained = new HashSet<>();
      final Map<Long, Integer> torn = new HashMap<>();
      for (final Op op : ops) {
        final int fate = random.nextInt(3);
        if (fate == 1) {
          retained.add(op.seq);
        } else if (fate == 2 && op.kind == WRITE && op.bytes.length > 1) {
          torn.put(op.seq, 1 + random.nextInt(op.bytes.length - 1));
        }
      }
      // A surviving marker means the crash interrupted a commit, so an acknowledged one leaves none.
      crash(destination, boundary, retained, torn, marker && !acknowledged);
      return acknowledged;
    }

    void crash(final Path destination, final long boundary, final Set<Long> retained, final Map<Long, Integer> torn,
        final boolean marker) throws IOException {
      writeStateDir(path, destination, CrashStateMaterializer.materialize(ops, DATA, boundary, retained, torn),
          CrashStateMaterializer.materialize(ops, REVISIONS, boundary, retained, torn), marker);
    }
  }

  private static Path createBase(final Path root) throws IOException {
    final Path path = Files.createDirectories(root).resolve("base");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .storeDiffs(false)
                                             .customCommitTimestamps(true)
                                             .build());
      try (final var session = db.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        writer.insertNumberValueAsFirstChild(1);
        writer.commit(null, time(1));
      }
    }
    return path;
  }

  private static Attempt record(final Path path, final int... history) throws IOException {
    Databases.clearGlobalCaches();
    final PowerLossRecorder recorder = new PowerLossRecorder();
    // The materializer starts empty. Seed both files with exactly the bytes from the previous open.
    recorder.recordWrite(DATA, 0, Files.readAllBytes(dataFilePath(path)), WriteDurability.SYNC);
    recorder.recordWrite(REVISIONS, 0, Files.readAllBytes(revisionsFilePath(path)), WriteDurability.SYNC);
    // Database opens canonicalize paths; the recording provider must see the same root on macOS,
    // whose temp roots live behind the /var -> /private/var symlink.
    PowerLossRecordingStorage.install(path.toRealPath(), recorder);
    try (final var db = Databases.openJsonDatabase(path);
        final var session = db.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      checkHistory(session, history, history.length - 1);
      assertTrue(writer.moveToFirstChild());
      final int value = history[history.length - 1];
      writer.insertNumberValueAsFirstChild(value);
      writer.commit(null, time(value));
      final Attempt attempt = new Attempt(path, recorder.snapshotOps());
      checkHistory(session, history, history.length);
      return attempt;
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
  }

  private static Instant time(final int value) {
    return Instant.parse("2020-01-01T00:00:00Z").plusNanos(1000L * value);
  }

  private static void checkCold(final Path path, final int... history) {
    Databases.clearGlobalCaches();
    try (final var db = Databases.openJsonDatabase(path); final var session = db.beginResourceSession(RESOURCE)) {
      checkHistory(session, history, history.length);
    }
  }

  private static void checkRecovery(final Path path, final int... history) {
    checkCold(path, history);
    Databases.clearGlobalCaches();
    try (final var db = Databases.openJsonDatabase(path);
        final var session = db.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      checkHistory(session, history, history.length);
      assertTrue(writer.moveToFirstChild());
      writer.insertNumberValueAsFirstChild(4);
      writer.commit(null, time(4));
    }
    final int[] extended = Arrays.copyOf(history, history.length + 1);
    extended[history.length] = 4;
    checkCold(path, extended);
  }

  private static void checkHistory(final JsonResourceSession session, final int[] history, final int count) {
    assertEquals(count, session.getMostRecentRevisionNumber());
    final long[] timestamps = session.getHistoryTimestampsMicros();
    assertEquals(count, timestamps.length);
    String json = "[]";
    for (int i = 0; i < count; i++) {
      json = "[" + history[i] + (i == 0
          ? "]"
          : "," + json.substring(1));
      assertEquals(json, serializeRevision(session, i + 1));
      assertEquals(CommitTimestamps.toEpochMicros(time(history[i])), timestamps[count - i - 1]);
      try (final var reader = session.beginNodeReadOnlyTrx(i + 1)) {
        assertEquals(time(history[i]), reader.getRevisionTimestamp());
      }
    }
  }
}
