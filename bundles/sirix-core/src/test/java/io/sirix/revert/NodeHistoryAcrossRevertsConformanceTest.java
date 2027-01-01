package io.sirix.revert;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.page.pax.PreparedLongReader;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.io.IOStorage;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.CommitTimestamps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207: the history of a node lists every revision in which the node changed, also after
 * reverts. Each reader of the history is compared with the tables of {@link RevertScript}, which
 * state what a walk over all revisions sees.
 */
@Verifies("VER-207")
final class NodeHistoryAcrossRevertsConformanceTest {

  private static final long[] JSON_KEYS = {RevertScript.JSON_OBJECT, RevertScript.JSON_A, RevertScript.JSON_C,
      RevertScript.JSON_Z, RevertScript.JSON_N, RevertScript.JSON_M};

  private static final int[][] JSON_HISTORIES = {RevertScript.UNCHANGED_HISTORY, RevertScript.WRITTEN_HISTORY,
      RevertScript.WRITTEN_HISTORY, RevertScript.Z_HISTORY, RevertScript.N_HISTORY, RevertScript.M_HISTORY};

  /** The two members that the fixture with a pruned revision holds from revision 1 on. */
  private static final long PRUNED_C = 3;

  private static final long PRUNED_D = 4;

  @TempDir
  Path temporary;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theReaderOfEveryRevisionReturnsTheHistoryUpToThatRevision(final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = scripted(versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      for (int revision = 1; revision <= RevertScript.HEAD; revision++) {
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revision);
            final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
          final int openReaders = openStorageReaders(session);
          for (int i = 0; i < JSON_KEYS.length; i++) {
            final int[] expected = RevertScript.upTo(JSON_HISTORIES[i], revision);
            assertArrayEquals(expected, RecordRevisionsLookup.revisionsFor(reader, JSON_KEYS[i]),
                "key " + JSON_KEYS[i] + " read at revision " + revision);
            assertArrayEquals(expected, RecordRevisionsLookup.revisionsFor(cursor, JSON_KEYS[i]),
                "key " + JSON_KEYS[i] + " read through a cursor at revision " + revision);
          }
          assertEquals(openReaders, openStorageReaders(session),
              "a history read closes the readers it opened: revision " + revision);
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theSessionReportsTheHistoryOfTheNewestRevision(final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = scripted(versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      for (int i = 0; i < JSON_KEYS.length; i++) {
        assertArrayEquals(JSON_HISTORIES[i], session.getRecordChangeRevisions(JSON_KEYS[i]), "key " + JSON_KEYS[i]);
      }
      assertArrayEquals(new int[0], session.getRecordChangeRevisions(99), "a key that was never allocated");
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theHistoryScanVisitsEveryChangeRevisionThatHoldsTheNode(final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = scripted(versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      assertEquals(list(RevertScript.WRITTEN_HISTORY), visited(session, RevertScript.JSON_A));
      assertEquals(List.of(1, 3, 7, 10, 14), visited(session, RevertScript.JSON_Z),
          "z is visited where it was created or brought back, not where it was removed or taken away");
      assertEquals(List.of(4), visited(session, RevertScript.JSON_N));
      assertEquals(List.of(5, 9), visited(session, RevertScript.JSON_M));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theValueRunsCoverEveryRevisionThatHoldsTheNodeExactlyOnce(final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = scripted(versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      assertEquals(List.of("1-1", "2-2", "3-3", "4-4", "5-6", "7-7", "8-8", "9-9", "10-11", "12-12", "13-13", "14-15"),
          runs(session, RevertScript.JSON_A));
      assertEquals(List.of("1-1", "3-4", "7-7", "10-10", "14-14"), runs(session, RevertScript.JSON_Z));
      assertEquals(List.of("4-4"), runs(session, RevertScript.JSON_N));
      assertEquals(List.of("5-6", "9-9"), runs(session, RevertScript.JSON_M));
      assertEquals(List.of("1-15"), runs(session, RevertScript.JSON_OBJECT));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPreparedLongReaderReadsEveryRevisionThroughTheHistory(final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = scripted(versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx();
        final StorageEngineReader pin = session.beginStorageEngineReader()) {
      assertTrue(cursor.moveTo(RevertScript.JSON_C));
      final PreparedLongReader reader = PreparedLongReader.forPersistentMembers(pin, cursor.getNameKey(),
          cursor.getPathNodeKey(), 1 << 16, RevertScript.JSON_C);
      for (int revision = 1; revision <= RevertScript.HEAD; revision++) {
        assertTrue(reader.tryRead(RevertScript.JSON_C, revision), "c at revision " + revision);
        assertEquals(RevertScript.C_VALUES[revision], reader.value(), "c at revision " + revision);
      }
      final long boundBytes = (long) RevertScript.WRITTEN_HISTORY.length * (Integer.BYTES + Long.BYTES) + Long.BYTES;
      assertEquals(boundBytes, reader.historyBytes(), "the reader bound the complete history of c");
    }
  }

  /**
   * Two members of one name on one page, with different histories: {@code c} of the first object
   * changed in revisions 1, 2 and 4, {@code c} of the second in 1, 3, 4 and 5. Revision 4 is a revert
   * to revision 1. The reader binds both histories in one pass over the page.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPreparedLongReaderCompletesTheHistoryOfEveryMemberOfAPage(final VersioningType versioning) {
    final Path path = temporary.resolve("members-" + versioning);
    final long first = 3;
    final long second = 5;
    try (final Database<JsonResourceSession> database = RevertScript.createJson(path, versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"c\":10},{\"c\":100}]"),
          JsonNodeTrx.Commit.NO);
      writer.commit(); // 1
      assertTrue(writer.moveTo(first));
      writer.setNumberValue(20);
      writer.commit(); // 2
      assertTrue(writer.moveTo(second));
      writer.setNumberValue(300);
      writer.commit(); // 3
      writer.revertTo(1);
      writer.commit(); // 4
      assertTrue(writer.moveTo(second));
      writer.setNumberValue(500);
      writer.commit(); // 5
    }
    Databases.clearGlobalCaches();
    final long[] firstValues = {0, 10, 20, 20, 10, 10};
    final long[] secondValues = {0, 100, 100, 300, 100, 500};
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx();
        final StorageEngineReader pin = session.beginStorageEngineReader()) {
      assertTrue(cursor.moveTo(second));
      final int nameKey = cursor.getNameKey();
      final long pathKey = cursor.getPathNodeKey();
      assertTrue(cursor.moveTo(first));
      assertEquals(nameKey, cursor.getNameKey(), "fixture: key " + first + " is the first member c");
      assertArrayEquals(new int[] {1, 2, 4}, RecordRevisionsLookup.revisionsFor(pin, first));
      assertArrayEquals(new int[] {1, 3, 4, 5}, RecordRevisionsLookup.revisionsFor(pin, second));

      final int openReaders = openStorageReaders(session);
      final PreparedLongReader reader =
          PreparedLongReader.forPersistentMembers(pin, nameKey, pathKey, 1 << 16, first, second);
      for (int revision = 1; revision <= 5; revision++) {
        assertTrue(reader.tryRead(first, revision), "first c at revision " + revision);
        assertEquals(firstValues[revision], reader.value(), "first c at revision " + revision);
        assertTrue(reader.tryRead(second, revision), "second c at revision " + revision);
        assertEquals(secondValues[revision], reader.value(), "second c at revision " + revision);
      }
      final long boundBytes = (3L + 4L) * (Integer.BYTES + Long.BYTES) + 2L * Long.BYTES;
      assertEquals(boundBytes, reader.historyBytes(), "the reader bound the complete history of each member");
      assertEquals(openReaders, openStorageReaders(session), "binding closes the readers it opened");
    }
  }

  /**
   * The revision before a revert is needed to complete a history. When retention has pruned it
   * (VER-303), the history read of a node from before the revert says so, and a prepared reader reads
   * the values revision by revision.
   */
  @Test
  void aPrunedRevisionBeforeARevertEndsAHistoryReadButNotAPreparedReader() throws IOException {
    final Path path = temporary.resolve("pruned");
    final long c = PRUNED_C;
    final long d = PRUNED_D;
    final long created = writeWithThePrunedRevisionBeforeARevert(path);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx();
        final StorageEngineReader pin = session.beginStorageEngineReader()) {
      assertThrows(SirixRevisionPrunedException.class, () -> session.getRecordChangeRevisions(c));
      assertArrayEquals(new int[] {5}, session.getRecordChangeRevisions(created),
          "a node created after the revert needs no revision from before it");
      assertTrue(cursor.moveTo(c));
      final int openReaders = openStorageReaders(session);
      final PreparedLongReader reader =
          PreparedLongReader.forPersistentMembers(pin, cursor.getNameKey(), cursor.getPathNodeKey(), 1 << 16, c, d);
      final long[] values = {0, 10, 20, 0, 10, 50};
      for (final int revision : new int[] {5, 4, 2, 1}) {
        assertTrue(reader.tryRead(c, revision), "c at revision " + revision);
        assertEquals(values[revision], reader.value(), "c at revision " + revision);
        assertTrue(reader.tryRead(d, revision), "d at revision " + revision);
        assertEquals(7, reader.value(), "d at revision " + revision);
      }
      assertThrows(SirixRevisionPrunedException.class, () -> reader.tryRead(c, 3));
      assertEquals(0, reader.historyBytes(), "no incomplete history is bound");
      assertEquals(openReaders, openStorageReaders(session), "a refused history closes the readers it opened");
    }
  }

  /**
   * VER-207: only a node whose history needs the pruned revision is read exactly. A member created
   * after the revert needs no older revision, so its history stays prepared although the keys bound
   * before it on the page were refused.
   */
  @Test
  void aPrunedRevisionBeforeARevertLeavesTheHistoryOfALaterNodePrepared() throws IOException {
    final Path path = temporary.resolve("pruned-later-node");
    final long created = writeWithThePrunedRevisionBeforeARevert(path);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx();
        final StorageEngineReader pin = session.beginStorageEngineReader()) {
      assertTrue(created > PRUNED_D, "fixture: the refused keys stand before the new one on the page");
      assertTrue(cursor.moveTo(created));
      final int openReaders = openStorageReaders(session);
      final PreparedLongReader reader = PreparedLongReader.forPersistentMembers(pin, cursor.getNameKey(),
          cursor.getPathNodeKey(), 1 << 16, PRUNED_C, PRUNED_D, created);
      assertTrue(reader.tryRead(created, 5));
      assertEquals(9, reader.value());
      assertEquals(Integer.BYTES + 2L * Long.BYTES, reader.historyBytes(),
          "the one revision of the new member is bound, and nothing of the refused keys");
      assertTrue(reader.tryRead(PRUNED_C, 5));
      assertEquals(50, reader.value());
      assertTrue(reader.tryRead(PRUNED_D, 2));
      assertEquals(7, reader.value());
      assertThrows(SirixRevisionPrunedException.class, () -> reader.tryRead(PRUNED_C, 3));
      assertEquals(openReaders, openStorageReaders(session), "binding closes the readers it opened");
    }
  }

  /**
   * Revisions 2 and 3 write {@code c}, revision 4 reverts to revision 1, revision 5 writes {@code c}
   * and creates a member. Revision 3, the one before the revert, is then marked as pruned.
   *
   * @return the key of the member that revision 5 created
   */
  private static long writeWithThePrunedRevisionBeforeARevert(final Path path) throws IOException {
    final long c = PRUNED_C;
    final long created;
    final Path revisions;
    final long timestampMicros;
    try (final Database<JsonResourceSession> database = RevertScript.createJson(path, VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"c\":10,\"d\":7}]"), JsonNodeTrx.Commit.NO);
      writer.commit(); // 1
      for (int revision = 2; revision <= 3; revision++) {
        assertTrue(writer.moveTo(c));
        writer.setNumberValue(10 * revision);
        writer.commit();
      }
      writer.revertTo(1);
      writer.commit(); // 4
      assertTrue(writer.moveTo(c));
      writer.setNumberValue(50);
      writer.insertObjectRecordAsRightSibling("e", new NumberValue(9));
      created = writer.getNodeKey();
      writer.commit(); // 5
      revisions = session.getResourceConfig().getResource().resolve("data").resolve(IOStorage.REVISIONS_FILENAME);
      try (final JsonNodeReadOnlyTrx third = session.beginNodeReadOnlyTrx(3)) {
        timestampMicros = CommitTimestamps.toEpochMicros(third.getRevisionTimestamp());
      }
    }
    final ByteBuffer tombstone = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE);
    try (final FileChannel channel = FileChannel.open(revisions, StandardOpenOption.WRITE)) {
      IOStorage.writePrunedRevisionRecord(tombstone, timestampMicros);
      channel.write(tombstone.flip(), IOStorage.revisionsFileOffset(3));
    }
    Databases.clearGlobalCaches();
    return created;
  }

  /**
   * A JSON resource created without stored node history has no list to complete: the session reports
   * none and its scans look at every revision, so they are right across reverts as they are.
   */
  @Test
  void aJsonResourceWithoutStoredHistoryIsScannedRevisionByRevision() {
    final Path path = temporary.resolve("no-history");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RevertScript.RESOURCE)
                                                              .storeNodeHistory(false)
                                                              .buildPathSummary(true)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        RevertScript.writeJson(writer);
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      assertArrayEquals(new int[0], session.getRecordChangeRevisions(RevertScript.JSON_Z));
      try (final JsonNodeReadOnlyTrx head = session.beginNodeReadOnlyTrx()) {
        assertNull(RecordRevisionsLookup.revisionsFor(head, RevertScript.JSON_A));
      }
      assertEquals(list(RevertScript.Z_REVISIONS), visited(session, RevertScript.JSON_Z));
      assertEquals(list(RevertScript.M_REVISIONS), visited(session, RevertScript.JSON_M));
      assertEquals(List.of("1-1", "3-3", "4-4", "7-7", "10-10", "14-14"), runs(session, RevertScript.JSON_Z));
      assertEquals(RevertScript.HEAD, visited(session, RevertScript.JSON_A).size(), "a is in every revision");
    }
  }

  @Test
  void aWriterThatStagedARevertReportsTheStagedRevisionWhenItChangesTheNode() {
    try (final Database<JsonResourceSession> database = scripted(VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.revertTo(2); // a holds the write of revision 2 again; revision 15 shows the one of revision 1
      final int[] staged = new int[RevertScript.WRITTEN_HISTORY.length + 1];
      System.arraycopy(RevertScript.WRITTEN_HISTORY, 0, staged, 0, RevertScript.WRITTEN_HISTORY.length);
      staged[staged.length - 1] = RevertScript.HEAD + 1;
      assertArrayEquals(staged, RecordRevisionsLookup.revisionsFor(writer, RevertScript.JSON_A));
      assertArrayEquals(RevertScript.Z_HISTORY, RecordRevisionsLookup.revisionsFor(writer, RevertScript.JSON_Z),
          "z is absent in revision 15 and in the staged revision");
      writer.rollback();
    }
  }

  @Test
  void aRevisionAppearsOnceHoweverOftenItsCommitWroteTheNode() {
    try (
        final Database<JsonResourceSession> database =
            RevertScript.createJson(temporary.resolve("twice"), VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\"}"), JsonNodeTrx.Commit.NO);
      writer.commit(); // 1
      assertTrue(writer.moveTo(2));
      writer.setStringValue("first write");
      writer.setStringValue("second write");
      writer.commit(); // 2
      assertArrayEquals(new int[] {1, 2}, session.getRecordChangeRevisions(2));
      assertEquals(List.of("1-1", "2-2"), runs(session, 2));
      assertEquals(List.of(1, 2), visited(session, 2));
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void anXmlResourceHasNoStoredHistoryAndItsScansVisitEveryRevisionThatHoldsTheNode(final VersioningType versioning) {
    final Path path = temporary.resolve("xml-" + versioning);
    try (final Database<XmlResourceSession> database = RevertScript.createXml(path, versioning);
        final XmlResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      RevertScript.writeXml(writer);
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      assertArrayEquals(new int[0], session.getRecordChangeRevisions(RevertScript.XML_Z));
      try (final XmlNodeReadOnlyTrx head = session.beginNodeReadOnlyTrx()) {
        assertNull(RecordRevisionsLookup.revisionsFor(head, RevertScript.XML_Z));
      }
      final List<Integer> visited = new ArrayList<>();
      session.scanRecordHistory(RevertScript.XML_Z, (revision, dataRecord) -> visited.add(revision));
      assertEquals(list(RevertScript.Z_REVISIONS), visited);
      final List<String> runs = new ArrayList<>();
      session.scanValueRuns(RevertScript.XML_Z, (from, to, dataRecord) -> runs.add(from + "-" + to));
      assertEquals(List.of("1-1", "3-3", "4-4", "7-7", "10-10", "14-14"), runs);
      final List<Integer> root = new ArrayList<>();
      session.scanRecordHistory(RevertScript.XML_ROOT, (revision, dataRecord) -> root.add(revision));
      assertEquals(RevertScript.HEAD, root.size(), "the root element is in every revision");
    }
  }

  /** Write the script, close everything and reopen cold, so that no reader answers from a cache. */
  private Database<JsonResourceSession> scripted(final VersioningType versioning) {
    final Path path = temporary.resolve("json-" + versioning);
    try (final Database<JsonResourceSession> database = RevertScript.createJson(path, versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      RevertScript.writeJson(writer);
    }
    Databases.clearGlobalCaches();
    return Databases.openJsonDatabase(path);
  }

  /** The storage readers the session tracks as open; a reader that was not closed stays in it. */
  private static int openStorageReaders(final JsonResourceSession session) {
    return ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
  }

  private static List<Integer> visited(final JsonResourceSession session, final long key) {
    final List<Integer> visited = new ArrayList<>();
    session.scanRecordHistory(key, (revision, dataRecord) -> {
      assertEquals(key, dataRecord.getNodeKey());
      visited.add(revision);
    });
    return visited;
  }

  private static List<String> runs(final JsonResourceSession session, final long key) {
    final List<String> runs = new ArrayList<>();
    session.scanValueRuns(key, (from, to, dataRecord) -> runs.add(from + "-" + to));
    return runs;
  }

  private static List<Integer> list(final int[] revisions) {
    final List<Integer> list = new ArrayList<>(revisions.length);
    for (final int revision : revisions) {
      list.add(revision);
    }
    return list;
  }
}
