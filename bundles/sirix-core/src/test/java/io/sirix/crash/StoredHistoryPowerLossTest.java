package io.sirix.crash;

import io.sirix.access.Databases;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.OpKind;
import io.sirix.crash.PowerLossRecorder.TargetFile;
import io.sirix.durability.ModelledHistory;
import io.sirix.durability.Phrases;
import io.sirix.durability.StoredHistory;
import io.sirix.durability.StoredHistory.Plan;
import io.sirix.durability.StoredXmlHistory;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * No loss across a crash: a random history of {@link StoredHistory} is cut off at every write and
 * every force of its last step, in the resource and in the resource of its derived indexes. The
 * writes in flight are lost, applied or torn. The reopened store holds the revisions from before
 * the step or those from after it, each of them whole through the cursor and every index, and goes
 * on.
 *
 * <p>
 * The small files beside the two data files are taken as they were at the moment of the crash;
 * {@link DirectoryCrashModel} is about losing those. {@code -Dsirix.history.crashes=N} crashes
 * every step of N histories for each of the four stores, {@code -Dsirix.history.seed} is the first
 * seed.
 */
@Isolated
final class StoredHistoryPowerLossTest {

  private static final int COUNT = Integer.getInteger("sirix.history.crashes", 0);
  private static final long SEED = Long.getLong("sirix.history.seed", 1);
  private static final int STEPS = Integer.getInteger("sirix.history.steps", COUNT == 0
      ? 3
      : 6);
  private static final int RECORDS = Integer.getInteger("sirix.history.records", 8);

  /** Stands for the content of a directory in {@link #smallFiles}. */
  private static final byte[] IS_DIRECTORY = new byte[0];

  private enum InFlight {
    LOST, APPLIED, TORN
  }

  @TempDir
  Path directory;

  private final AtomicLong sequence = new AtomicLong();
  private final Map<Path, PowerLossRecorder> recorders = new TreeMap<>();
  private final TreeMap<Long, Map<Path, byte[]>> smallFiles = new TreeMap<>();
  private int states;

  @AfterEach
  void clearCaches() {
    PowerLossRecordingStorage.uninstall();
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "{0}, window {1}")
  @CsvSource({"FULL, 1", "DIFFERENTIAL, 2", "INCREMENTAL, 3", "SLIDING_SNAPSHOT, 8"})
  @Verifies("TXN-204")
  @Verifies("TXN-401")
  void everyRevisionIsWholeAfterACrashAtAnyWrite(final VersioningType versioning, final int window) throws IOException {
    histories(versioning, window, false, false);
  }

  /** The same with compressed texts and with whole values of the projection below the value page. */
  @ParameterizedTest(name = "{0}, window {1}, XML {2}")
  @CsvSource({"FULL, 1, false", "DIFFERENTIAL, 3, false", "INCREMENTAL, 8, false", "SLIDING_SNAPSHOT, 2, false",
      "FULL, 2, true", "DIFFERENTIAL, 8, true", "INCREMENTAL, 3, true", "SLIDING_SNAPSHOT, 3, true"})
  @Verifies("FMT-275")
  @Verifies("FMT-276")
  void everySymbolTableAndValueIsWholeAfterACrashAtAnyWrite(final VersioningType versioning, final int window,
      final boolean xml) {
    Phrases.withDictionaries(true, () -> {
      try {
        histories(versioning, window, true, xml);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
  }

  private void histories(final VersioningType versioning, final int window, final boolean valuePage, final boolean xml)
      throws IOException {
    for (int i = 0; i < Math.max(1, COUNT); i++) {
      crash(new Plan(versioning, window, SEED + i, RECORDS, 9_000, valuePage), xml, directory.resolve("recorded-" + i));
      PowerLossRecordingStorage.uninstall();
      Databases.clearGlobalCaches();
      recorders.clear();
      smallFiles.clear();
    }
    System.out.printf("%s, %s, window %d, value page %b: %d histories from seed %d, %d steps, %d crashed stores read%n",
        xml
            ? "XML"
            : "JSON",
        versioning, window, valuePage, Math.max(1, COUNT), SEED, STEPS, states);
  }

  private void crash(final Plan plan, final boolean xml, final Path recorded) throws IOException {
    PowerLossRecordingStorage.install(recorded, resource -> recorders.computeIfAbsent(
        recorded.toAbsolutePath().normalize().relativize(resource.toAbsolutePath().normalize()), ignored -> {
          final PowerLossRecorder recorder = new PowerLossRecorder(sequence);
          recorder.setOpListener(op -> remember(recorded, op.seq));
          return recorder;
        }));
    final ModelledHistory history = xml
        ? new StoredXmlHistory(plan, plan.symbolTables(), recorded)
        : new StoredHistory(plan, recorded);
    history.create();
    for (int step = 1; step <= STEPS; step++) {
      Databases.clearGlobalCaches();
      final ModelledHistory before = history.continuedAt(recorded, history.newestRevision());
      final long start = sequence.get();
      final String what = history.step();
      if (COUNT > 0 || step == STEPS) {
        crashDuring(plan + ", step " + step + ": " + what, start, before, history);
      }
    }
    if (plan.symbolTables()) {
      final Phrases.Use use = history.valuePageUse();
      assertTrue((xml || use.symbolTables() > 0) && use.valueKeys() > 0,
          plan + ": the store uses its value page, " + use);
    }
  }

  /** The files beside the data files as they are after an operation. */
  private synchronized void remember(final Path recorded, final long instant) {
    final Map<Path, byte[]> files = new TreeMap<>();
    final Map<Path, byte[]> last = smallFiles.isEmpty()
        ? Map.of()
        : smallFiles.lastEntry().getValue();
    try (Stream<Path> paths = Files.walk(recorded)) {
      for (final Path path : (Iterable<Path>) paths::iterator) {
        final Path name = recorded.relativize(path);
        if (Files.isDirectory(path)) {
          files.put(name, IS_DIRECTORY);
        } else if (target(name) == null) {
          try {
            final byte[] bytes = Files.readAllBytes(path);
            final byte[] known = last.get(name);
            files.put(name, Arrays.equals(bytes, known)
                ? known
                : bytes);
          } catch (final NoSuchFileException e) {
            // Replaced by the other resource's thread while this one looked.
          }
        }
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    smallFiles.put(instant, files);
  }

  private static TargetFile target(final Path name) {
    return switch (name.getFileName().toString()) {
      case "sirix.data" -> TargetFile.DATA;
      case "sirix.revisions" -> TargetFile.REVISIONS;
      default -> null;
    };
  }

  private void crashDuring(final String what, final long start, final ModelledHistory before,
      final ModelledHistory after) throws IOException {
    final Map<Path, List<Op>> operations = new HashMap<>();
    recorders.forEach((resource, recorder) -> operations.put(resource, recorder.snapshotOps()));
    final Set<Integer> stored = new HashSet<>();
    final Set<Integer> read = new HashSet<>();
    final long end = sequence.get();
    for (long instant = start; instant < end; instant++) {
      for (final InFlight inFlight : InFlight.values()) {
        final Path crashed = directory.resolve("crashed-" + states);
        final int content = materialize(operations, instant, start, inFlight, crashed);
        if (stored.add(content)) {
          states++;
          read.add(recover(
              what + ", crash at operation " + (instant - start) + " of " + (end - start) + ", in flight " + inFlight,
              crashed, before, after));
        }
        Databases.clearGlobalCaches();
        Databases.removeDatabase(crashed);
      }
    }
    assertTrue(read.contains(before.newestRevision()) && read.contains(after.newestRevision()),
        what + ": the crashes reach both sides of the step, found " + read);
  }

  private int materialize(final Map<Path, List<Op>> operations, final long instant, final long start,
      final InFlight inFlight, final Path crashed) throws IOException {
    int content = 1;
    for (final Map.Entry<Path, byte[]> file : smallFiles.floorEntry(instant).getValue().entrySet()) {
      final Path path = crashed.resolve(file.getKey());
      if (file.getValue() == IS_DIRECTORY) {
        Files.createDirectories(path);
        continue;
      }
      Files.createDirectories(path.getParent());
      Files.write(path, file.getValue());
      if (!path.endsWith(".lock")) {
        content = 31 * content + Arrays.hashCode(file.getValue());
      }
    }
    for (final Map.Entry<Path, List<Op>> resource : operations.entrySet()) {
      final Set<Long> applied = new HashSet<>();
      final Map<Long, Integer> torn = new HashMap<>();
      for (final Op op : resource.getValue()) {
        if (op.seq > instant) {
          break;
        }
        if (inFlight == InFlight.TORN && op.seq >= start && op.kind == OpKind.WRITE) {
          torn.put(op.seq, op.bytes.length / 2);
        } else if (inFlight != InFlight.LOST) {
          applied.add(op.seq);
        }
      }
      final Path data = crashed.resolve(resource.getKey()).resolve("data");
      Files.createDirectories(data);
      for (final TargetFile target : TargetFile.values()) {
        final byte[] bytes = CrashStateMaterializer.materialize(resource.getValue(), target, instant, applied, torn);
        Files.write(data.resolve(target == TargetFile.DATA
            ? "sirix.data"
            : "sirix.revisions"), bytes);
        content = 31 * content + Arrays.hashCode(bytes);
      }
    }
    return content;
  }

  private static int recover(final String what, final Path crashed, final ModelledHistory before,
      final ModelledHistory after) {
    try {
      final int newest = after.recoveredRevision(crashed);
      assertTrue(newest == before.newestRevision() || newest == after.newestRevision(),
          what + ": the store opened at revision " + newest + " instead of " + before.newestRevision() + " or "
              + after.newestRevision());
      final ModelledHistory history = (newest == after.newestRevision()
          ? after
          : before).continuedAt(crashed, newest);
      history.everyRevision(crashed, newest, what, true);
      Databases.clearGlobalCaches();
      final String next = history.step();
      history.everyRevision(crashed, history.newestRevision(), what + ", then " + next, true);
      return newest;
    } catch (final RuntimeException e) {
      throw new AssertionError(what + ": the store failed", e);
    }
  }
}
