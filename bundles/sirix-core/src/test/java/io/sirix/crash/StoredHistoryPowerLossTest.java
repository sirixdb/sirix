package io.sirix.crash;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.OpKind;
import io.sirix.crash.PowerLossRecorder.TargetFile;
import io.sirix.durability.ModelledHistory;
import io.sirix.durability.Phrases;
import io.sirix.durability.RepeatedNamesHistory;
import io.sirix.durability.StoredHistory;
import io.sirix.durability.StoredHistory.Plan;
import io.sirix.durability.StoredXmlHistory;
import io.sirix.durability.XmlTypeNameHistory;
import io.sirix.index.hot.ExhaustiveStructuralChecks;
import io.sirix.index.hot.LongListStore;
import io.sirix.index.name.CollidingNamesStore;
import io.sirix.index.projection.BuildThenEditHistory;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
 * every step of N histories for JSON and XML with each versioning type and each of the windows 1,
 * 2, 3 and 8, {@code -Dsirix.history.seed} is the first seed. It does the same for the stores with
 * long posting lists.
 */
@Isolated
@ExtendWith(ExhaustiveStructuralChecks.class)
final class StoredHistoryPowerLossTest {

  private static final int COUNT = Integer.getInteger("sirix.history.crashes", 0);
  private static final long SEED = Long.getLong("sirix.history.seed", 1);
  private static final int STEPS = Integer.getInteger("sirix.history.steps", COUNT == 0
      ? 3
      : 6);
  private static final int RECORDS = Integer.getInteger("sirix.history.records", 8);

  private static final int[] EVERY_WINDOW = {1, 2, 3, 8};

  /** Stands for the content of a directory in {@link #smallFiles}. */
  private static final byte[] IS_DIRECTORY = new byte[0];

  private enum InFlight {
    LOST, APPLIED, TORN
  }

  @TempDir
  Path directory;

  /**
   * The stores name their files by the real path, and the recording storage compares with it. On
   * macOS the temporary directory lies behind a link.
   */
  @BeforeEach
  void realDirectory() throws IOException {
    directory = directory.toRealPath();
  }

  private final AtomicLong sequence = new AtomicLong();
  private final Map<Path, PowerLossRecorder> recorders = new TreeMap<>();
  private final TreeMap<Long, Map<Path, byte[]>> smallFiles = new TreeMap<>();
  private int states;

  @AfterEach
  void clearCaches() {
    PowerLossRecordingStorage.uninstall();
    Databases.clearGlobalCaches();
  }

  /** Four stores of each kind in every build; every type with every window when asked to. */
  static Stream<Arguments> stores() {
    return stores(new int[] {1, 2, 3, 8}, new int[] {1, 2, 3, 8});
  }

  static Stream<Arguments> storesWithValuePage() {
    return stores(new int[] {1, 3, 8, 2}, new int[] {2, 8, 3, 3});
  }

  /** The windows of every build are in the order of the versioning types. */
  private static Stream<Arguments> stores(final int[] jsonWindows, final int[] xmlWindows) {
    final List<Arguments> stores = new ArrayList<>();
    for (final boolean xml : new boolean[] {false, true}) {
      for (final VersioningType versioning : VersioningType.values()) {
        final int[] windows = COUNT > 0
            ? EVERY_WINDOW
            : new int[] {(xml
                ? xmlWindows
                : jsonWindows)[versioning.ordinal()]};
        for (final int window : windows) {
          stores.add(Arguments.of(versioning, window, xml));
        }
      }
    }
    return stores.stream();
  }

  @ParameterizedTest(name = "{0}, window {1}, XML {2}")
  @MethodSource("stores")
  @Verifies("TXN-204")
  @Verifies("TXN-401")
  void everyRevisionIsWholeAfterACrashAtAnyWrite(final VersioningType versioning, final int window, final boolean xml)
      throws IOException {
    histories(versioning, window, false, xml);
  }

  /** The same with compressed texts and with whole values of the projection below the value page. */
  @ParameterizedTest(name = "{0}, window {1}, XML {2}")
  @MethodSource("storesWithValuePage")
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

  /**
   * The first commit, later ones, a return to the empty revision by a revert and by a truncation:
   * each of them stopped at every write, because each could lose the type name or enter it twice.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-505")
  void theTypeNameIsEnteredOnceAfterACrashAtAnyWrite(final VersioningType versioning) throws IOException {
    final Path recorded = directory.resolve("recorded-type-name");
    record(recorded);
    crash(versioning + ", type name", new XmlTypeNameHistory(versioning, 3, recorded), recorded,
        XmlTypeNameHistory.STEPS, true);
  }

  /**
   * The creation of the resource writes the type name. Stopped at any write it leaves no resource,
   * one that is refused, or a whole one: never one that opens without the name.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-505")
  void aResourceThatOpensAfterACrashOfItsCreationHasTheTypeName(final VersioningType versioning) throws IOException {
    final Path recorded = directory.resolve("recorded-creation");
    record(recorded);
    final XmlTypeNameHistory history = new XmlTypeNameHistory(versioning, 3, recorded);
    history.create();
    Databases.clearGlobalCaches();
    final Map<Path, List<Op>> operations = new HashMap<>();
    recorders.forEach((resource, recorder) -> operations.put(resource, recorder.snapshotOps()));
    final Map<String, Integer> outcomes = new TreeMap<>();
    for (final long instant : smallFiles.keySet()) {
      for (final InFlight inFlight : InFlight.values()) {
        final Path crashed = directory.resolve("crashed-" + states++);
        materialize(operations, instant, 0, inFlight, crashed);
        String outcome;
        try {
          outcome = "revision " + history.recoveredRevision(crashed);
          history.continuedAt(crashed, 0).typeNameOfTheEmptyRevision(crashed);
        } catch (final RuntimeException refused) {
          outcome = "refused";
        }
        outcomes.merge(outcome, 1, Integer::sum);
        Databases.clearGlobalCaches();
        Databases.removeDatabase(crashed);
      }
    }
    assertTrue(outcomes.containsKey("revision 0"), () -> "the whole resource opens: " + outcomes);
    assertTrue(Set.of("refused", "revision 0").containsAll(outcomes.keySet()), outcomes::toString);
  }

  /** A path class has the names of its nodes in each revision, whichever write was the last one. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-504")
  void collidingNamesAreWholeAfterACrashAtAnyWrite(final VersioningType versioning) throws IOException {
    final Path recorded = directory.resolve("recorded-names");
    record(recorded);
    crash(versioning + ", colliding names", new CollidingNamesStore(versioning, recorded), recorded,
        CollidingNamesStore.STEPS, true);
  }

  /** A path class has the flag of a repeated name in the revisions that it was committed with. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-506")
  @Verifies("TXN-915")
  void theFlagOfARepeatedNameIsWholeAfterACrashAtAnyWrite(final VersioningType versioning) throws IOException {
    final Path recorded = directory.resolve("recorded-repeated-names");
    record(recorded);
    crash(versioning + ", repeated names", new RepeatedNamesHistory(versioning, recorded), recorded,
        RepeatedNamesHistory.STEPS, true);
  }

  /**
   * Lists above and below the limit of a plain posting in the PATH, CAS, NAME and VALIDTIME index.
   * Each kind of step is stopped at every write: an edit, a load, a removal of most records, a
   * revert, a truncation, a rollback and two or more commits that run into each other.
   */
  @ParameterizedTest(name = "{0}, window {1}")
  @MethodSource("storesWithLongLists")
  @Verifies("FMT-290")
  void longPostingListsAreWholeAfterACrashAtAnyWrite(final VersioningType versioning, final int window)
      throws IOException {
    for (int i = 0; i < Math.max(1, COUNT); i++) {
      final Path recorded = directory.resolve("recorded-lists-" + i);
      record(recorded);
      final LongListStore.Plan plan =
          new LongListStore.Plan(versioning, window, SEED + 100L * i + 10L * versioning.ordinal() + window, 160, 0);
      final LongListStore store = new LongListStore(plan, recorded);
      crash(plan.toString(), store, recorded, LongListStore.KINDS_OF_STEPS, true);
      PowerLossRecordingStorage.uninstall();
      Databases.clearGlobalCaches();
      recorders.clear();
      smallFiles.clear();
      System.out.printf("LONG-LISTS %s: %d crashed stores read so far, %s%n", plan, states, store.seen());
    }
  }

  /** One window for each type in every build, all of them when asked to. */
  static Stream<Arguments> storesWithLongLists() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : EVERY_WINDOW) {
        if (COUNT > 0 || window == EVERY_WINDOW[versioning.ordinal()]) {
          stores.add(Arguments.of(versioning, window));
        }
      }
    }
    return stores.stream();
  }

  /**
   * A projection whose build and first edits are one transaction is there as a whole, or not at all.
   */
  @ParameterizedTest
  @MethodSource("buildThenEditHistories")
  @Verifies("TXN-914")
  void aProjectionEditedByItsBuildIsWholeAfterACrashAtAnyWrite(final VersioningType versioning,
      final AfterCommitState afterCommit) throws IOException {
    final Path recorded = directory.resolve("recorded-build-then-edit");
    record(recorded);
    crash(versioning + ", " + afterCommit + ", build then edit",
        new BuildThenEditHistory(versioning, afterCommit, recorded), recorded, BuildThenEditHistory.STEPS, true);
  }

  private static Stream<Arguments> buildThenEditHistories() {
    return Stream.of(VersioningType.values())
                 .flatMap(versioning -> Stream.of(AfterCommitState.KEEP_OPEN, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)
                                              .map(afterCommit -> Arguments.of(versioning, afterCommit)));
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

  /** Keeps every write and every force of the stores below {@code recorded} from now on. */
  private void record(final Path recorded) {
    PowerLossRecordingStorage.install(recorded, resource -> recorders.computeIfAbsent(
        recorded.toAbsolutePath().normalize().relativize(resource.toAbsolutePath().normalize()), ignored -> {
          final PowerLossRecorder recorder = new PowerLossRecorder(sequence);
          recorder.setOpListener(op -> remember(recorded, op.seq));
          return recorder;
        }));
  }

  private void crash(final Plan plan, final boolean xml, final Path recorded) throws IOException {
    record(recorded);
    final ModelledHistory history = xml
        ? new StoredXmlHistory(plan, plan.symbolTables(), recorded)
        : new StoredHistory(plan, recorded);
    crash(plan.toString(), history, recorded, STEPS, COUNT > 0);
    if (plan.symbolTables()) {
      final Phrases.Use use = history.valuePageUse();
      assertTrue((xml || use.symbolTables() > 0) && use.valueKeys() > 0,
          plan + ": the store uses its value page, " + use);
    }
  }

  /** Writes a history of {@code steps} steps and crashes the last of them, or every one. */
  private void crash(final String plan, final ModelledHistory history, final Path recorded, final int steps,
      final boolean every) throws IOException {
    history.create();
    for (int step = 1; step <= steps; step++) {
      Databases.clearGlobalCaches();
      final ModelledHistory before = history.continuedAt(recorded, history.newestRevision());
      final long start = sequence.get();
      final String what = history.step();
      if (every || step == steps) {
        crashDuring(plan + ", step " + step + ": " + what, start, before, history);
      }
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
            final byte[] bytes = path.endsWith(".lock")
                ? lockFile(path)
                : Files.readAllBytes(path);
            final byte[] known = last.get(name);
            files.put(name, Arrays.equals(bytes, known)
                ? known
                : bytes);
          } catch (final NoSuchFileException _) {
            // Replaced by the other resource's thread while this one looked.
          }
        }
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    smallFiles.put(instant, files);
  }

  /**
   * The lock file of the open database. Its first octet is locked and never written; Windows refuses
   * to read a locked octet, so the read starts behind it.
   */
  private static byte[] lockFile(final Path path) throws IOException {
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      final ByteBuffer bytes = ByteBuffer.allocate(Math.toIntExact(channel.size()));
      if (bytes.capacity() > 1) {
        bytes.position(1);
        while (bytes.hasRemaining() && channel.read(bytes, bytes.position()) >= 0) {
          // Until the end of the file or of the buffer.
        }
      }
      return bytes.array();
    }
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
      // Commits that run into each other are one step: a crash can leave the first ones of them.
      assertTrue(
          newest == before.newestRevision() || newest == after.newestRevision()
              || before.newestRevision() < newest && newest < after.newestRevision(),
          what + ": the store opened at revision " + newest + " instead of " + before.newestRevision() + " or "
              + after.newestRevision());
      final ModelledHistory history = (newest == after.newestRevision() || newest > before.newestRevision()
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
