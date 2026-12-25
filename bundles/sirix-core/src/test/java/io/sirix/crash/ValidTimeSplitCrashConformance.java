package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIdentityIndexOracle;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.WriteDurability;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplit;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static io.brackit.query.util.path.Path.parse;
import static io.brackit.query.util.path.PathParser.Type.JSON;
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

/**
 * The commit of a three-record split loses power at every write and force it makes, each time with
 * the writes that were not forced lost, kept and torn. The resource opens with the revision before
 * the call or with the complete one after it, every index agrees, and the next split works.
 */
@Verifies("VTP-403")
final class ValidTimeSplitCrashConformance {
  private static final String BEFORE = """
      [{"id":1,"Aa":1,"validFrom":"2026-01-01T00:00:00Z","validTo":"2026-07-01T00:00:00Z","city":"Berlin"},\
      {"id":2,"Aa":2,"validFrom":"2026-01-01T00:00:00Z","city":"Berlin"},\
      {"id":3,"Aa":3,"validTo":"2026-07-01T00:00:00Z","city":"Berlin"}]""";
  private static final long[] KEYS = {2, 8, 13};
  private static final ValidTimeRange PORTION = ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T00:00:00Z");
  private static final ValidTimeSplitPatch PATCH =
      ValidTimeSplitPatch.forJson("[{\"op\":\"replace\",\"path\":\"/city\",\"value\":\"Munich\"}]");

  @TempDir
  Path directory;

  private enum Fate {
    LOST, KEPT, TORN
  }

  private static void split(final JsonNodeTrx wtx, final boolean isUpdate) {
    if (isUpdate) {
      ValidTimeSplit.update(wtx, KEYS, 0, KEYS.length, PORTION, PATCH);
    } else {
      ValidTimeSplit.delete(wtx, KEYS, 0, KEYS.length, PORTION);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aCrashLeavesTheOldOrTheCompleteNewRevision(final boolean isUpdate) throws IOException {
    final Path base = directory.resolve("base");
    create(base);
    final PowerLossRecorder recorder = new PowerLossRecorder();
    // The materializer starts empty, so both files begin with the bytes of revision 1.
    recorder.recordWrite(DATA, 0, Files.readAllBytes(dataFilePath(base)), WriteDurability.SYNC);
    recorder.recordWrite(REVISIONS, 0, Files.readAllBytes(revisionsFilePath(base)), WriteDurability.SYNC);
    clearCaches();
    PowerLossRecordingStorage.install(base.toRealPath(), recorder);
    final String after;
    try (final var database = Databases.openJsonDatabase(base);
        final var session = database.beginResourceSession(RESOURCE);
        final var wtx = session.beginNodeTrx()) {
      split(wtx, isUpdate);
      wtx.commit();
      after = serializeRevision(session, 2);
    } finally {
      PowerLossRecordingStorage.uninstall();
    }
    assertEquals(isUpdate
        ? 3
        : 0, after.split("Munich", -1).length - 1);
    final List<Op> ops = recorder.snapshotOps();
    assertTrue(ops.size() > 4, "the commit was recorded: " + ops);

    final Set<Integer> outcomes = new TreeSet<>();
    for (int boundary = 2; boundary <= ops.size(); boundary++) {
      for (final Fate fate : Fate.values()) {
        final Path crashed = directory.resolve("crash-" + boundary + "-" + fate);
        final boolean isAcknowledged = boundary == ops.size();
        crash(base, crashed, ops, boundary, fate, !isAcknowledged);
        final int revision = check(crashed, after, isUpdate);
        assertTrue(!isAcknowledged || revision == 2, "an acknowledged split was lost");
        outcomes.add(revision);
        PowerLossSimulationTest.deleteRecursive(crashed);
      }
    }
    assertEquals(Set.of(1, 2), outcomes, "the crashes fall before and after the new revision becomes durable");
  }

  private static void create(final Path path) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    clearCaches();
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("validFrom", "validTo")
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE); final var wtx = session.beginNodeTrx()) {
        JsonIdentityIndexOracle.declare(wtx);
        session.getWtxIndexController(wtx.getRevisionNumber())
               .createIndexes(
                   Set.of(IndexDefs.createValidTimeIdxDef(
                       Set.of(parse("/[]/validFrom", JSON), parse("/[]/validTo", JSON)), 0, IndexDef.DbType.JSON)),
                   wtx);
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(BEFORE), JsonNodeTrx.Commit.NO);
        wtx.commit();
      }
    }
  }

  private static void crash(final Path base, final Path crashed, final List<Op> ops, final long boundary,
      final Fate fate, final boolean marker) throws IOException {
    final Set<Long> kept = new HashSet<>();
    final Map<Long, Integer> torn = new HashMap<>();
    for (final Op op : ops) {
      if (fate == Fate.KEPT) {
        kept.add(op.seq);
      } else if (fate == Fate.TORN && op.kind == WRITE && op.bytes.length > 1) {
        torn.put(op.seq, op.bytes.length / 2);
      }
    }
    writeStateDir(base, crashed, CrashStateMaterializer.materialize(ops, DATA, boundary, kept, torn),
        CrashStateMaterializer.materialize(ops, REVISIONS, boundary, kept, torn), marker);
  }

  /** @return the newest revision after the crash */
  private static int check(final Path crashed, final String after, final boolean isUpdate) {
    clearCaches();
    try (final var database = Databases.openJsonDatabase(crashed);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      assertEquals(BEFORE, serializeRevision(session, 1));
      assertIndexesAgree(session, 1);
      if (newest == 2) {
        assertEquals(after, serializeRevision(session, 2));
        assertIndexesAgree(session, 2);
      }
      try (final var wtx = session.beginNodeTrx()) {
        if (newest == 2) {
          wtx.revertTo(1);
          wtx.commit();
        }
        split(wtx, isUpdate);
        wtx.commit();
      }
      final int last = session.getMostRecentRevisionNumber();
      assertEquals(newest == 2
          ? 4
          : 2, last);
      assertEquals(after, serializeRevision(session, last));
      assertIndexesAgree(session, last);
      return newest;
    }
  }

  private static void assertIndexesAgree(final JsonResourceSession session, final int revision) {
    try (final var rtx = session.beginNodeReadOnlyTrx(revision)) {
      JsonIdentityIndexOracle.assertIndexes(rtx, rtx);
      final IntervalDomain domain = new IntervalDomain();
      final var tree = ValidTimeIntervalIndexFactory.createReaderTree(rtx.getStorageEngineReader(), 0, domain);
      for (int month = 2; month <= 8; month++) {
        final int[] valid = new int[1];
        tree.stabHalfOpen(domain.point(Instant.parse("2026-0" + month + "-01T00:00:00Z")), key -> valid[0]++);
        assertEquals(expected(serializeRevision(session, revision), month), valid[0], "month " + month);
      }
    }
  }

  /** The number of records that are valid at the start of the month; their bounds sort as text. */
  private static int expected(final String records, final int month) {
    int valid = 0;
    final String t = "2026-0" + month;
    for (final String record : records.split("\\{\"id\"", -1)) {
      if (record.length() > 1 && bound(record, "validFrom", "0000").compareTo(t) <= 0
          && bound(record, "validTo", "9999").compareTo(t) > 0) {
        valid++;
      }
    }
    return valid;
  }

  private static String bound(final String record, final String name, final String open) {
    final int start = record.indexOf("\"" + name + "\":\"");
    return start < 0
        ? open
        : record.substring(start + name.length() + 4, start + name.length() + 11);
  }

  private static void clearCaches() {
    Databases.clearGlobalCaches();
    JsonIdentityIndexOracle.clearCaches();
  }
}
