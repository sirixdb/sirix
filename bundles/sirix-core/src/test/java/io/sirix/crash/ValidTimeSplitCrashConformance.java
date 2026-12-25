package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIdentityIndexOracle;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.crash.PowerLossRecorder.Op;
import io.sirix.crash.PowerLossRecorder.WriteDurability;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.XmlIndexOracle;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.validtime.ValidTimeRange;
import io.sirix.service.validtime.ValidTimeSplit;
import io.sirix.service.validtime.ValidTimeSplitPatch;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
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

  private static final String XML_BEFORE = "<r><c validFrom=\"2026-01-01T00:00:00Z\" validTo=\"2026-07-01T00:00:00Z\">"
      + "<city>Berlin</city></c><c validFrom=\"2026-01-01T00:00:00Z\"><city>Berlin</city></c>"
      + "<c validTo=\"2026-07-01T00:00:00Z\"><city>Berlin</city></c></r>";
  private static final long[] XML_KEYS = {2, 7, 11};
  private static final ValidTimeSplitPatch XML_PATCH =
      ValidTimeSplitPatch.forXml("[{\"op\":\"replace\",\"path\":\"city\",\"value\":\"Munich\"}]");

  @TempDir
  Path directory;

  private enum Fate {
    LOST, KEPT, TORN
  }

  /** The three records in one data model. */
  private enum Model {
    JSON {
      @Override
      void create(final Path path) {
        createJson(path);
      }

      @Override
      String split(final Path path, final boolean isUpdate) {
        try (final var database = Databases.openJsonDatabase(path);
            final var session = database.beginResourceSession(RESOURCE);
            final var wtx = session.beginNodeTrx()) {
          ValidTimeSplitCrashConformance.split(wtx, isUpdate);
          wtx.commit();
          return serializeRevision(session, 2);
        }
      }

      @Override
      int check(final Path crashed, final String after, final boolean isUpdate) {
        return checkJson(crashed, after, isUpdate);
      }
    },
    XML {
      @Override
      void create(final Path path) {
        createXml(path);
      }

      @Override
      String split(final Path path, final boolean isUpdate) {
        try (final var database = Databases.openXmlDatabase(path);
            final var session = database.beginResourceSession(RESOURCE);
            final var wtx = session.beginNodeTrx()) {
          ValidTimeSplitCrashConformance.split(wtx, isUpdate);
          wtx.commit();
          return serialize(session, 2);
        }
      }

      @Override
      int check(final Path crashed, final String after, final boolean isUpdate) {
        return checkXml(crashed, after, isUpdate);
      }
    };

    /** Creates revision 1. */
    abstract void create(Path path);

    /** Splits the records and commits. @return revision 2 */
    abstract String split(Path path, boolean isUpdate);

    /** @return the newest revision after the crash */
    abstract int check(Path crashed, String after, boolean isUpdate);
  }

  private static void split(final JsonNodeTrx wtx, final boolean isUpdate) {
    if (isUpdate) {
      ValidTimeSplit.update(wtx, KEYS, 0, KEYS.length, PORTION, PATCH);
    } else {
      ValidTimeSplit.delete(wtx, KEYS, 0, KEYS.length, PORTION);
    }
  }

  private static void split(final XmlNodeTrx wtx, final boolean isUpdate) {
    if (isUpdate) {
      ValidTimeSplit.update(wtx, XML_KEYS, 0, XML_KEYS.length, PORTION, XML_PATCH);
    } else {
      ValidTimeSplit.delete(wtx, XML_KEYS, 0, XML_KEYS.length, PORTION);
    }
  }

  @ParameterizedTest
  @CsvSource({"JSON,true", "JSON,false", "XML,true", "XML,false"})
  void aCrashLeavesTheOldOrTheCompleteNewRevision(final Model model, final boolean isUpdate) throws IOException {
    final Path base = directory.resolve("base");
    model.create(base);
    final PowerLossRecorder recorder = new PowerLossRecorder();
    // The materializer starts empty, so both files begin with the bytes of revision 1.
    recorder.recordWrite(DATA, 0, Files.readAllBytes(dataFilePath(base)), WriteDurability.SYNC);
    recorder.recordWrite(REVISIONS, 0, Files.readAllBytes(revisionsFilePath(base)), WriteDurability.SYNC);
    clearCaches();
    PowerLossRecordingStorage.install(base.toRealPath(), recorder);
    final String after;
    try {
      after = model.split(base, isUpdate);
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
        final int revision = model.check(crashed, after, isUpdate);
        assertTrue(!isAcknowledged || revision == 2, "an acknowledged split was lost");
        outcomes.add(revision);
        PowerLossSimulationTest.deleteRecursive(crashed);
      }
    }
    assertEquals(Set.of(1, 2), outcomes, "the crashes fall before and after the new revision becomes durable");
  }

  private static void createJson(final Path path) {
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

  private static void createXml(final Path path) {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    clearCaches();
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("@validFrom", "@validTo")
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE); final var wtx = session.beginNodeTrx()) {
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(XmlIndexOracle.definitions(), wtx);
        wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(XML_BEFORE), XmlNodeTrx.Commit.No);
        wtx.commit();
      }
    }
  }

  private static String serialize(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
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

  private static int checkXml(final Path crashed, final String after, final boolean isUpdate) {
    clearCaches();
    try (final var database = Databases.openXmlDatabase(crashed);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      assertEquals(XML_BEFORE, serialize(session, 1));
      assertXmlIndexesAgree(session, 1);
      if (newest == 2) {
        assertEquals(after, serialize(session, 2));
        assertXmlIndexesAgree(session, 2);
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
      assertEquals(after, serialize(session, last));
      assertXmlIndexesAgree(session, last);
      return newest;
    }
  }

  private static void assertXmlIndexesAgree(final XmlResourceSession session, final int revision) {
    try (final var rtx = session.beginNodeReadOnlyTrx(revision)) {
      XmlIndexOracle.assertIndexesAgree(rtx);
    }
  }

  private static int checkJson(final Path crashed, final String after, final boolean isUpdate) {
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
