package io.sirix.revert;

import io.sirix.access.Databases;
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
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207: the history of a node lists every revision in which the node changed, also after
 * reverts. Each reader of the history is compared with the tables of {@link RevertScript}, which
 * state what a walk over all revisions sees.
 */
final class NodeHistoryAcrossRevertsConformanceTest {

  private static final long[] JSON_KEYS = {RevertScript.JSON_OBJECT, RevertScript.JSON_A, RevertScript.JSON_C,
      RevertScript.JSON_Z, RevertScript.JSON_N, RevertScript.JSON_M};

  private static final int[][] JSON_HISTORIES = {RevertScript.UNCHANGED_HISTORY, RevertScript.WRITTEN_HISTORY,
      RevertScript.WRITTEN_HISTORY, RevertScript.Z_HISTORY, RevertScript.N_HISTORY, RevertScript.M_HISTORY};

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
          for (int i = 0; i < JSON_KEYS.length; i++) {
            final int[] expected = RevertScript.upTo(JSON_HISTORIES[i], revision);
            assertArrayEquals(expected, RecordRevisionsLookup.revisionsFor(reader, JSON_KEYS[i]),
                "key " + JSON_KEYS[i] + " read at revision " + revision);
            assertArrayEquals(expected, RecordRevisionsLookup.revisionsFor(cursor, JSON_KEYS[i]),
                "key " + JSON_KEYS[i] + " read through a cursor at revision " + revision);
          }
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
      session.scanRecordHistory(RevertScript.XML_Z, (revision, record) -> visited.add(revision));
      assertEquals(list(RevertScript.Z_REVISIONS), visited);
      final List<String> runs = new ArrayList<>();
      session.scanValueRuns(RevertScript.XML_Z, (from, to, record) -> runs.add(from + "-" + to));
      assertEquals(List.of("1-1", "3-3", "4-4", "7-7", "10-10", "14-14"), runs);
      final List<Integer> root = new ArrayList<>();
      session.scanRecordHistory(RevertScript.XML_ROOT, (revision, record) -> root.add(revision));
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

  private static List<Integer> visited(final JsonResourceSession session, final long key) {
    final List<Integer> visited = new ArrayList<>();
    session.scanRecordHistory(key, (revision, record) -> {
      assertEquals(key, record.getNodeKey());
      visited.add(revision);
    });
    return visited;
  }

  private static List<String> runs(final JsonResourceSession session, final long key) {
    final List<String> runs = new ArrayList<>();
    session.scanValueRuns(key, (from, to, record) -> runs.add(from + "-" + to));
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
