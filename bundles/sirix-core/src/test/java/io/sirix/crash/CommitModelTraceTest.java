package io.sirix.crash;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.OpKind;
import io.sirix.crash.PowerLossRecorder.TargetFile;
import io.sirix.crash.PowerLossRecorder.WriteDurability;
import io.sirix.io.IOStorage;
import io.sirix.io.RevisionFileData;
import io.sirix.io.StorageChannels;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.io.fault.ModelTrace;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static io.sirix.crash.PowerLossRecorder.TargetFile.DATA;
import static io.sirix.crash.PowerLossRecorder.TargetFile.REVISIONS;
import static io.sirix.crash.PowerLossSimulationTest.RESOURCE;
import static io.sirix.crash.PowerLossSimulationTest.dataFilePath;
import static io.sirix.crash.PowerLossSimulationTest.revisionsFilePath;
import static io.sirix.crash.PowerLossSimulationTest.writeStateDir;

/**
 * Writes the traces against which {@code docs/model-checking/commit/Commit.tla} is checked.
 *
 * <p>
 * Every write, force and cut of the two files is one event. Its state is read from the files with
 * the reader of the product: once as a process sees them, and once as the device holds them when it
 * stored nothing that no completed force covered. Run with {@code SIRIX_MODEL_TRACES} set to a
 * directory.
 */
@Isolated
@EnabledIfEnvironmentVariable(named = "SIRIX_MODEL_TRACES", matches = ".+",
    disabledReason = "writes traces for docs/model-checking")
final class CommitModelTraceTest {

  private static final int REVISIONS_IN_STATE = 20;

  private static final int RING_START = IOStorage.tailLogEntryOffsetAtIndex(0);

  @TempDir
  private Path directory;

  private final List<Map<String, Object>> events = new ArrayList<>();

  /** The operations since the last power failure, headed by the bytes that both files held then. */
  private final List<Op> history = new ArrayList<>();

  private final Map<Long, Integer> attemptOfTimestamp = new HashMap<>();

  private Path root;

  private Path store;

  private ResourceConfiguration configuration;

  private int attempt;

  private int stores;

  private boolean recording;

  private Predicate<String> failure = _ -> false;

  /** The class of operation at which the process stops, and the files of that moment. */
  private Predicate<Op> stop = _ -> false;

  private Path stopped;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  @AfterEach
  void tearDown() {
    StorageChannels.decorateWriterChannels(null);
  }

  @Test
  void commitsUntilRecordsLeaveTheTailLog() throws IOException {
    begin();
    open();
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int revision = 1; revision <= 17; revision++) {
        commit(writer);
      }
    }
    close();
    open();
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      commit(writer);
    }
    close();
    end("commits");
  }

  @Test
  void processStopsAtEveryStepOfACommit() throws IOException {
    for (final String step : List.of("Record", "Pages", "RingS", "ForceData", "SlotS", "SlotP")) {
      begin();
      open();
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        commit(writer);
        commit(writer);
        stopAt(step);
        commit(writer);
      }
      continueAfterStop();
      open();
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        commit(writer);
      }
      close();
      end("stop-" + step);
    }
  }

  @Test
  void powerFailsDuringACommitAndItsRecovery() throws IOException {
    for (final String kept : List.of("none", "torn-primary", "only-primary", "only-secondary", "marker-lost",
        "only-record")) {
      begin();
      open();
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        commit(writer);
        commit(writer);
        stopAt("SlotP");
        commit(writer);
      }
      failPower(kept);
      open();
      stopAt("ForceData");
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        commit(writer);
      }
      failPower("none");
      open();
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        commit(writer);
      }
      close();
      end("power-" + kept);
    }
  }

  @Test
  void aForceFails() throws IOException {
    for (final String force : List.of("ForceData 1", "ForceData 2", "ForceRevs 1")) {
      begin();
      open();
      final boolean eviction = force.startsWith("ForceRevs");
      final JsonNodeTrx writer = session.beginNodeTrx();
      for (int revision = 1; revision <= (eviction
          ? 15
          : 2); revision++) {
        commit(writer);
      }
      failAt(force);
      commitThatFails(writer);
      closeQuietly(writer);
      close();
      open();
      try (final JsonNodeTrx next = session.beginNodeTrx()) {
        commit(next);
        commit(next);
      }
      close();
      end("failed-" + force.replace(" ", ""));
    }
  }

  @Test
  void aWriteFailsInTheFirstPhase() throws IOException {
    for (final boolean sameWriter : new boolean[] {true, false}) {
      begin();
      open();
      final JsonNodeTrx writer = session.beginNodeTrx();
      commit(writer);
      failAt("Record 1");
      commitThatFails(writer);
      if (sameWriter) {
        commitAgain(writer);
        writer.close();
      } else {
        writer.rollback();
        writer.close();
        try (final JsonNodeTrx next = session.beginNodeTrx()) {
          commit(next);
        }
      }
      close();
      end(sameWriter
          ? "ordinary-retry"
          : "ordinary-rollback");
    }
  }

  @Test
  void truncations() throws IOException {
    for (final String step : List.of("", "ForceRevs", "SlotS", "SlotP", "CutData", "CutRevs")) {
      for (final boolean power : new boolean[] {false, true}) {
        if (step.isEmpty() && power) {
          continue;
        }
        begin();
        open();
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          commit(writer);
          commit(writer);
          commit(writer);
        }
        if (!step.isEmpty()) {
          stopAt(step);
        }
        try (final var writer = session.beginStorageEngineWriter()) {
          writer.truncateTo(1);
        }
        if (step.isEmpty()) {
          close();
        } else if (power) {
          failPower("none");
        } else {
          continueAfterStop();
        }
        open();
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          commit(writer);
        }
        close();
        end("truncate-" + (step.isEmpty()
            ? "whole"
            : (power
                ? "power-"
                : "stop-") + step));
      }
    }
  }

  /** Without the marker nobody recovers, so the truncation itself has to copy the one good beacon. */
  @Test
  void aTruncationMeetsOneWholeBeacon() throws IOException {
    begin();
    open();
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      commit(writer);
      commit(writer);
      stopAt("SlotP");
      commit(writer);
    }
    failPower("marker-lost");
    open();
    try (final var writer = session.beginStorageEngineWriter()) {
      writer.truncateTo(1);
    }
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      commit(writer);
    }
    close();
    end("truncate-one-beacon");
  }

  // ---- the program -----------------------------------------------------------------------------

  private void begin() throws IOException {
    events.clear();
    history.clear();
    attemptOfTimestamp.clear();
    attempt = 0;
    root = directory.toRealPath().resolve("run-" + stores++);
    store = Files.createDirectories(root).resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final var created = Databases.openJsonDatabase(store)) {
      created.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).storeDiffs(false).build());
      try (final var opened = created.beginResourceSession(RESOURCE)) {
        configuration = opened.getResourceConfig();
      }
    }
    seed();
    attemptOfTimestamp.put(ByteBuffer.wrap(Files.readAllBytes(revisionsFilePath(store)))
                                     .order(ByteOrder.LITTLE_ENDIAN)
                                     .getLong((int) IOStorage.revisionsFileOffset(0) + Long.BYTES),
        0);
    StorageChannels.decorateWriterChannels((file, channel, writeThrough) -> file.startsWith(root)
        ? new FailingChannel(channel, file.endsWith(IOStorage.REVISIONS_FILENAME)
            ? REVISIONS
            : DATA, writeThrough)
        : channel);
  }

  private void end(final String name) throws IOException {
    StorageChannels.decorateWriterChannels(null);
    ModelTrace.write("commit", name, events);
  }

  private void open() {
    Databases.clearGlobalCaches();
    recording = true;
    database = Databases.openJsonDatabase(store);
    session = database.beginResourceSession(RESOURCE);
    // What the open put back into the revisions file did not go through a writer.
    noteHealedRecords();
    event("Open", history);
  }

  private void close() {
    session.close();
    database.close();
    event("Close", history);
  }

  private static void closeQuietly(final JsonNodeTrx writer) {
    try {
      writer.close();
    } catch (final RuntimeException reported) {
      // The failure was reported before.
    }
  }

  private void insert(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    if (writer.hasFirstChild()) {
      writer.moveToFirstChild();
      writer.insertNumberValueAsFirstChild(attempt);
    } else {
      writer.insertArrayAsFirstChild();
    }
  }

  private void commit(final JsonNodeTrx writer) {
    insert(writer);
    commitAgain(writer);
  }

  private void commitAgain(final JsonNodeTrx writer) {
    attempt++;
    writer.commit();
    event("Committed", history);
  }

  private void commitThatFails(final JsonNodeTrx writer) {
    insert(writer);
    attempt++;
    try {
      writer.commit();
    } catch (final RuntimeException expected) {
      failure = _ -> false;
      event("CommitFailed", history);
      return;
    }
    throw new IllegalStateException("the commit has to fail");
  }

  private void failAt(final String operation) {
    final int[] left = {Integer.parseInt(operation.substring(operation.indexOf(' ') + 1))};
    final String kind = operation.substring(0, operation.indexOf(' '));
    failure = seen -> seen.equals(kind) && --left[0] == 0;
  }

  private void stopAt(final String step) {
    stopped = null;
    stop = op -> classify(op).equals(step);
  }

  /** The process ended: the files stay as it saw them. */
  private void continueAfterStop() throws IOException {
    session.close();
    database.close();
    store = stopped;
    attempt = attemptAtStop;
    event("Stop", history);
  }

  /** The power fails at the instant of the stop. */
  private void failPower(final String kept) throws IOException {
    session.close();
    database.close();
    history.clear();
    history.addAll(frozen);
    final Set<Long> applied = new HashSet<>();
    final Map<Long, Integer> torn = new HashMap<>();
    if (!kept.equals("none")) {
      final Op primary = lastWrite(IOStorage.PRIMARY_BEACON_OFFSET);
      final Op secondary = lastWrite(IOStorage.SECONDARY_BEACON_OFFSET);
      switch (kept) {
        case "torn-primary" -> {
          torn.put(primary.seq, Integer.BYTES + ByteBuffer.wrap(primary.bytes).order(ByteOrder.LITTLE_ENDIAN).getInt());
          applied.add(secondary.seq);
        }
        case "only-secondary" -> applied.add(secondary.seq);
        case "only-record" -> applied.add(history.reversed()
                                                 .stream()
                                                 .filter(op -> op.kind == OpKind.WRITE && op.file == REVISIONS)
                                                 .findFirst()
                                                 .orElseThrow().seq);
        default -> applied.add(primary.seq);
      }
    }
    final long instant = history.getLast().seq;
    final Path destination = root.resolve("power-" + stores++);
    writeStateDir(stopped, destination, CrashStateMaterializer.materialize(history, DATA, instant, applied, torn),
        CrashStateMaterializer.materialize(history, REVISIONS, instant, applied, torn), !kept.equals("marker-lost")
            && !kept.equals("only-record") && Files.exists(PowerLossSimulationTest.commitMarkerPath(stopped)));
    attempt = attemptAtStop;
    store = destination;
    seed();
    event("PowerFailure", history);
  }

  private Op lastWrite(final long offset) {
    return history.reversed()
                  .stream()
                  .filter(op -> op.kind == OpKind.WRITE && op.file == DATA && op.offset == offset)
                  .findFirst()
                  .orElseThrow();
  }

  /** From here on the device holds what the files hold. */
  private void seed() throws IOException {
    history.clear();
    final PowerLossRecorder seeds = new PowerLossRecorder(sequence);
    seeds.recordWrite(DATA, 0, Files.readAllBytes(dataFilePath(store)), WriteDurability.SYNC);
    seeds.recordWrite(REVISIONS, 0, Files.readAllBytes(revisionsFilePath(store)), WriteDurability.SYNC);
    seeds.recordForce(DATA, true);
    seeds.recordForce(REVISIONS, true);
    history.addAll(seeds.snapshotOps());
  }

  private final AtomicLong sequence = new AtomicLong();

  private void noteHealedRecords() {
    try {
      final byte[] live = Files.readAllBytes(revisionsFilePath(store));
      final Set<Long> all = new HashSet<>();
      history.forEach(op -> all.add(op.seq));
      final byte[] known = CrashStateMaterializer.materialize(history, REVISIONS, history.getLast().seq, all, Map.of());
      final PowerLossRecorder healed = new PowerLossRecorder(sequence);
      for (int revision = 0; revision < REVISIONS_IN_STATE; revision++) {
        final int offset = (int) IOStorage.revisionsFileOffset(revision);
        final byte[] now = slice(live, offset, IOStorage.REVISIONS_FILE_RECORD_SIZE);
        if (!Arrays.equals(now, slice(known, offset, IOStorage.REVISIONS_FILE_RECORD_SIZE))) {
          healed.recordWrite(REVISIONS, offset, now, WriteDurability.NONE);
        }
      }
      history.addAll(healed.snapshotOps());
    } catch (final IOException failed) {
      throw new UncheckedIOException(failed);
    }
  }

  private static byte[] slice(final byte[] bytes, final int offset, final int length) {
    return offset >= bytes.length
        ? new byte[length]
        : Arrays.copyOfRange(bytes, offset, offset + length);
  }

  // ---- the events ------------------------------------------------------------------------------

  private static String classify(final Op op) {
    if (op.kind == OpKind.FORCE) {
      return op.file == DATA
          ? "ForceData"
          : "ForceRevs";
    }
    if (op.kind == OpKind.TRUNCATE) {
      return op.file == DATA
          ? "CutData"
          : "CutRevs";
    }
    if (isZero(op.bytes)) {
      return op.file == DATA
          ? "ExtendData"
          : "Extend";
    }
    if (op.file == REVISIONS) {
      return op.offset < IOStorage.REVISIONS_RECORDS_START
          ? "Superblock"
          : "Record";
    }
    if (op.offset >= IOStorage.DATA_REGION_START) {
      return "Pages";
    }
    if (op.offset < IOStorage.PRIMARY_BEACON_OFFSET) {
      return "Superblock";
    }
    final String slot = op.offset < IOStorage.SECONDARY_BEACON_OFFSET
        ? "P"
        : "S";
    return (op.offset % IOStorage.BEACON_SLOT_BYTES >= RING_START
        ? "Ring"
        : "Slot") + slot;
  }

  private static boolean isZero(final byte[] bytes) {
    for (final byte value : bytes) {
      if (value != 0) {
        return false;
      }
    }
    return true;
  }

  private void operation(final Op op) {
    history.add(op);
    if (!recording) {
      return;
    }
    if (op.kind == OpKind.WRITE && op.file == REVISIONS && !isZero(op.bytes)) {
      for (int at = 0; at + IOStorage.REVISIONS_FILE_RECORD_SIZE <= op.bytes.length; at +=
          IOStorage.REVISIONS_FILE_RECORD_SIZE) {
        final long timestamp = ByteBuffer.wrap(op.bytes).order(ByteOrder.LITTLE_ENDIAN).getLong(at + Long.BYTES);
        attemptOfTimestamp.putIfAbsent(timestamp, attempt);
      }
    }
    final String name = classify(op);
    if (!events.isEmpty() && sameStep((String) events.getLast().get("name"), name)) {
      events.removeLast();
    }
    event(name.startsWith("Ring")
        ? "Ring"
        : name, history);
    if (stop.test(op)) {
      stop = _ -> false;
      recording = false;
      stopped = root.resolve("stopped-" + stores++);
      try {
        PowerLossSimulationTest.copyRecursive(store, stopped);
      } catch (final IOException failed) {
        throw new UncheckedIOException(failed);
      }
      // What the process does after the instant is no part of the trace.
      frozen = List.copyOf(history);
      attemptAtStop = attempt;
    }
  }

  private List<Op> frozen = List.of();

  private int attemptAtStop;

  /** Several writes of one step are one event with the state after the last. */
  private static boolean sameStep(final String before, final String now) {
    return before.equals(now) && (now.equals("Pages") || now.equals("Extend") || now.equals("ExtendData"))
        || before.equals("Ring") && now.startsWith("Ring");
  }

  private void event(final String name, final List<Op> operations) {
    if (!recording && !name.equals("Stop") && !name.equals("PowerFailure")) {
      return;
    }
    if (name.equals("Stop")) {
      history.clear();
      history.addAll(frozen);
    }
    final Map<String, Object> state = new LinkedHashMap<>();
    try {
      final long now = operations.getLast().seq;
      state.put("cache", image(Files.readAllBytes(dataFilePath(store)), Files.readAllBytes(revisionsFilePath(store))));
      state.put("disk", image(CrashStateMaterializer.materialize(operations, DATA, now, Set.of(), Map.of()),
          CrashStateMaterializer.materialize(operations, REVISIONS, now, Set.of(), Map.of())));
    } catch (final IOException failed) {
      throw new UncheckedIOException(failed);
    }
    state.put("marker", Files.exists(PowerLossSimulationTest.commitMarkerPath(store)));
    state.put("att", attempt);
    if (name.equals("Open") || name.equals("Committed")) {
      state.put("head", session.getMostRecentRevisionNumber());
    }
    events.add(ModelTrace.event(name, state));
  }

  /** What the reader of the product finds in the two files. */
  private Map<String, Object> image(final byte[] data, final byte[] revisions) throws IOException {
    final Path dataCopy = Files.write(root.resolve("image.data"), data);
    final Path revisionsCopy = Files.write(root.resolve("image.revisions"), revisions);
    final Map<String, Object> image = new LinkedHashMap<>();
    try (final FileChannel dataChannel = FileChannel.open(dataCopy, StandardOpenOption.READ, StandardOpenOption.WRITE);
        final FileChannel revisionsChannel =
            FileChannel.open(revisionsCopy, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
      final var reader = new FileChannelReader(dataChannel, revisionsChannel,
          new ByteHandlerPipeline(configuration.byteHandlePipeline), SerializationType.DATA, new PagePersister(),
          Caffeine.newBuilder().<Integer, RevisionFileData>build());
      image.put("P", beacon(reader.beaconRevisionOrMinusOne(IOStorage.PRIMARY_BEACON_OFFSET)));
      image.put("S", beacon(reader.beaconRevisionOrMinusOne(IOStorage.SECONDARY_BEACON_OFFSET)));
      image.put("ringP", ring(data, IOStorage.PRIMARY_BEACON_OFFSET));
      image.put("ringS", ring(data, IOStorage.SECONDARY_BEACON_OFFSET));
      image.put("rec", records(revisions));
      final List<Integer> whole = new ArrayList<>();
      for (int revision = 0; revision < REVISIONS_IN_STATE; revision++) {
        try {
          final var page = reader.readRevisionRootPage(revision, configuration);
          whole.add(attemptOf(page.getRevisionTimestampMicros()));
        } catch (final RuntimeException unreadable) {
          whole.add(-1);
        }
      }
      image.put("whole", whole);
    }
    return image;
  }

  private static int beacon(final int revision) {
    return revision < 0
        ? -2
        : revision;
  }

  private int attemptOf(final long timestamp) {
    return attemptOfTimestamp.getOrDefault(timestamp, 0);
  }

  private List<List<Integer>> ring(final byte[] data, final long slot) {
    final ByteBuffer view = ByteBuffer.wrap(data)
                                      .order(ByteOrder.LITTLE_ENDIAN)
                                      .position((int) slot)
                                      .slice()
                                      .order(ByteOrder.LITTLE_ENDIAN);
    final List<List<Integer>> ring = new ArrayList<>();
    for (int index = 0; index < IOStorage.REVISION_RECORD_TAIL_LOG_CAPACITY; index++) {
      final int base = IOStorage.tailLogEntryOffsetAtIndex(index);
      ring.add(IOStorage.tailLogEntryValidAt(view, base)
          ? List.of(view.getInt(base), attemptOf(view.getLong(base + 2 * Long.BYTES)))
          : List.of(-1, -1));
    }
    return ring;
  }

  private List<Integer> records(final byte[] revisions) {
    final ByteBuffer view = ByteBuffer.wrap(revisions).order(ByteOrder.LITTLE_ENDIAN);
    final List<Integer> records = new ArrayList<>();
    for (int revision = 0; revision < REVISIONS_IN_STATE; revision++) {
      final int at = (int) IOStorage.revisionsFileOffset(revision);
      final boolean valid = at + IOStorage.REVISIONS_FILE_RECORD_SIZE <= revisions.length
          && view.getLong(at + 2 * Long.BYTES) == IOStorage.revisionRecordChecksum(view.getLong(at),
              view.getLong(at + Long.BYTES), view.getLong(at + 3 * Long.BYTES));
      records.add(valid && view.getLong(at) != 0
          ? attemptOf(view.getLong(at + Long.BYTES))
          : -1);
    }
    return records;
  }

  /** Records what reaches the file, and fails an operation on demand. */
  private final class FailingChannel extends RecordingFileChannel {

    private final TargetFile target;

    private FailingChannel(final FileChannel channel, final TargetFile target, final boolean writeThrough) {
      super(channel, recorder(CommitModelTraceTest.this::operation), target, writeThrough
          ? WriteDurability.DSYNC
          : WriteDurability.NONE);
      this.target = target;
    }

    @Override
    public void force(final boolean metaData) throws IOException {
      failIfArmed(target == DATA
          ? "ForceData"
          : "ForceRevs");
      super.force(metaData);
    }

    @Override
    public int write(final ByteBuffer source, final long position) throws IOException {
      if (target == REVISIONS && position >= IOStorage.REVISIONS_RECORDS_START
          && source.remaining() == IOStorage.REVISIONS_FILE_RECORD_SIZE) {
        failIfArmed("Record");
      }
      return super.write(source, position);
    }

    private void failIfArmed(final String operation) throws IOException {
      if (failure.test(operation)) {
        failure = _ -> false;
        event("Failed" + operation, history);
        throw new IOException("injected failure of " + operation);
      }
    }
  }

  private PowerLossRecorder recorder(final Consumer<Op> listener) {
    final PowerLossRecorder recorder = new PowerLossRecorder(sequence);
    recorder.setOpListener(listener);
    return recorder;
  }
}
