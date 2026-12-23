package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.node.interfaces.Node;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** VER-206 and REST-222, including cold reads from committed pages. */
final class NodeRevisionTest {
  @TempDir
  Path directory;

  private static void check(final NodeCursor cursor, final long key, final int last, final int previous) {
    assertTrue(cursor.moveTo(key));
    if (cursor instanceof NodeReadOnlyTrx reader) {
      assertEquals(last, reader.getLastModifiedRevisionNumber(), "cursor last for " + key);
      assertEquals(previous, reader.getPreviousRevisionNumber(), "cursor previous for " + key);
    }
    final var node = cursor.getNode();
    assertEquals(last, node.getLastModifiedRevisionNumber(), "last for " + key);
    assertEquals(previous, node.getPreviousRevisionNumber(), "previous for " + key);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void jsonEditsChangeOnlyDirectlyAffectedRecords(final boolean counts) {
    final var path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(
          ResourceConfiguration.newBuilder("res").storeChildCount(counts).hashType(HashType.NONE).build());
      try (var session = db.beginResourceSession("res"); var w = session.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"x\":1,\"a\":[true],\"b\":[2,3]}"));
        w.moveTo(2);
        w.setObjectKeyName("y");
        w.commit();
        w.moveTo(3);
        w.insertNumberValueAsLastChild(12);
        w.setNumberValue(13);
        w.commit();
        w.moveTo(2);
        w.setNumberValue(2);
        w.setNumberValue(3);
        w.commit();
        w.moveTo(6);
        w.moveSubtreeToRightSibling(4);
        w.commit();
        w.moveTo(2);
        w.setNumberValue(99);
        w.rollback();
      }
    }
    Databases.clearGlobalCaches();
    try (var db = Databases.openJsonDatabase(path);
        var session = db.beginResourceSession("res");
        var first = session.beginNodeReadOnlyTrx(1);
        var third = session.beginNodeReadOnlyTrx(3);
        var latest = session.beginNodeReadOnlyTrx()) {
      for (final long key : new long[] {0, 2}) {
        final var closed = session.beginNodeReadOnlyTrx();
        assertTrue(closed.moveTo(key));
        closed.close();
        assertThrows(IllegalStateException.class, closed::getLastModifiedRevisionNumber);
        assertThrows(IllegalStateException.class, closed::getPreviousRevisionNumber);
      }
      check(first, 2, 1, -1);
      check(third, 2, 2, 1);
      check(third, 3, 3, 1);
      check(third, 8, 3, -1);
      check(latest, 0, 0, 0);
      check(latest, 1, 1, -1);
      check(latest, 2, 4, 2);
      check(latest, 3, 5, 3);
      check(latest, 4, 5, 3);
      check(latest, 5, 5, 1);
      if (counts) {
        assertEquals(3, latest.getChildCount());
      }
      check(latest, 6, 5, 1);
      check(latest, 7, 5, 1);
      check(latest, 8, 5, 3);
    }
  }

  @Test
  void interiorInsertBumpsNeighboursAndParentWithoutStoredCounts() {
    final var path = directory.resolve("interior");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("res").storeChildCount(false).build());
      try (var session = db.beginResourceSession("res"); var w = session.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,3,4]"));
        w.moveTo(2);
        w.insertNumberValueAsRightSibling(2);
        w.commit();
        try (var reader = session.beginNodeReadOnlyTrx()) {
          check(reader, 1, 2, 1);
          check(reader, 2, 2, 1);
          check(reader, 3, 2, 1);
          check(reader, 4, 1, -1);
          check(reader, 5, 2, -1);
        }
      }
    }
  }

  @Test
  void xmlOwnerMembershipRenameAndMove() throws Exception {
    final var path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openXmlDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = db.beginResourceSession("res"); var w = session.beginNodeTrx()) {
        w.insertElementAsFirstChild(new QNm("root"));
        w.insertElementAsFirstChild(new QNm("a"));
        w.insertElementAsRightSibling(new QNm("b"));
        w.commit();
        w.moveTo(2);
        w.insertNamespace(new QNm("urn:p", "p", ""));
        w.moveTo(2);
        w.insertAttribute(new QNm("name"), "initial");
        w.commit();
        w.moveTo(5);
        w.setValue("intermediate");
        w.setValue("final");
        w.moveTo(3);
        w.setName(new QNm("c"));
        w.commit();
        w.moveTo(3);
        w.moveSubtreeToFirstChild(2);
        w.commit();
        w.moveTo(5);
        w.remove();
        w.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (var db = Databases.openXmlDatabase(path);
        var session = db.beginResourceSession("res");
        var third = session.beginNodeReadOnlyTrx(3);
        var latest = session.beginNodeReadOnlyTrx()) {
      check(third, 2, 2, 1);
      check(third, 3, 3, 1);
      check(third, 4, 2, -1);
      check(third, 5, 3, 2);
      check(latest, 0, 0, 0);
      check(latest, 1, 4, 1);
      check(latest, 2, 5, 4);
      check(latest, 3, 4, 3);
      assertFalse(latest.moveTo(5));
      final var bytes = new ByteArrayOutputStream();
      XmlSerializer.newBuilder(session, bytes).emitRESTful().emitRESTSequence().emitMetaData().build().call();
      final var xml = bytes.toString(StandardCharsets.UTF_8);
      assertTrue(xml.contains("<rest:item>"), xml);
      bytes.reset();
      XmlSerializer.newBuilder(session, bytes)
                   .emitRESTful()
                   .emitRESTSequence()
                   .emitMetaData()
                   .prettyPrint()
                   .startNodeKey(2)
                   .build()
                   .call();
      final var leaf = bytes.toString(StandardCharsets.UTF_8);
      assertTrue(leaf.contains("<rest:item>"), leaf);
      assertTrue(leaf.contains("rest:lastModifiedRevision=\"5\""), leaf);
      bytes.reset();
      XmlSerializer.newBuilder(session, bytes).emitRESTful().emitRESTSequence().build().call();
      assertFalse(bytes.toString(StandardCharsets.UTF_8).contains("Revision="));
      bytes.reset();
      XmlSerializer.newBuilder(session, bytes).revisions(new int[] {1, 2}).emitMetaData().build().call();
      final var history = bytes.toString(StandardCharsets.UTF_8);
      assertTrue(history.contains("sdb:previousRevision=\"-1\""), history);
      assertTrue(history.contains("sdb:lastModifiedRevision=\"2\" sdb:previousRevision=\"1\""), history);
      assertTrue(xml.contains("rest:lastModifiedRevision=\"5\""), xml);
      assertTrue(xml.contains("rest:previousRevision=\"4\""), xml);
    }
  }

  @Test
  void revisionWidthsPreserveBothFieldsOnEveryRecordKind() {
    final var json = directory.resolve("json");
    final var xml = directory.resolve("xml");
    Databases.createJsonDatabase(new DatabaseConfiguration(json));
    Databases.createXmlDatabase(new DatabaseConfiguration(xml));
    final long jsonMaxKey;
    final long xmlMaxKey;
    try (var jsonDb = Databases.openJsonDatabase(json); var xmlDb = Databases.openXmlDatabase(xml)) {
      jsonDb.createResource(ResourceConfiguration.newBuilder("res").build());
      xmlDb.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = jsonDb.beginResourceSession("res"); var w = session.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("""
            {"a":[1,true,"s",null,{},[]],"b":true,"c":1,"d":"s","e":null,"f":{}}
            """));
        jsonMaxKey = exerciseWidths(w);
      }
      try (var session = xmlDb.beginResourceSession("res"); var w = session.beginNodeTrx()) {
        w.insertElementAsFirstChild(new QNm("root"));
        w.insertNamespace(new QNm("urn:p", "p", ""));
        w.moveTo(1);
        w.insertAttribute(new QNm("id"), "a");
        w.moveTo(1);
        w.insertTextAsFirstChild("text");
        w.insertCommentAsRightSibling("comment");
        w.insertPIAsRightSibling("target", "content");
        w.commit();
        xmlMaxKey = exerciseWidths(w);
      }
    }
    Databases.clearGlobalCaches();
    try (var db = Databases.openJsonDatabase(json);
        var session = db.beginResourceSession("res");
        var reader = session.beginNodeReadOnlyTrx()) {
      checkWideWidths(reader, jsonMaxKey);
    }
    try (var db = Databases.openXmlDatabase(xml);
        var session = db.beginResourceSession("res");
        var reader = session.beginNodeReadOnlyTrx()) {
      checkWideWidths(reader, xmlMaxKey);
    }
  }

  private static void checkWideWidths(final NodeCursor cursor, final long maxKey) {
    for (long key = 1; key <= maxKey; key++) {
      check(cursor, key, 8192, 64);
    }
  }

  private static long exerciseWidths(final NodeTrx writer) {
    assertTrue(writer.moveTo(1));
    assertEquals(1, writer.getLastModifiedRevisionNumber());
    assertEquals(-1, writer.getPreviousRevisionNumber());
    final var storage = writer.getStorageEngineWriter();
    final long maxKey = writer.getMaxNodeKey();
    for (long key = 1; key <= maxKey; key++) {
      for (final int revision : new int[] {63, 64, 8192}) {
        final Node node = storage.prepareRecordForModificationDocument(key);
        NodeRevisions.stamp(node, revision);
      }
      final Node read = storage.prepareRecordForModificationDocument(key);
      assertEquals(8192, read.getLastModifiedRevisionNumber(), "last for " + key);
      assertEquals(64, read.getPreviousRevisionNumber(), "previous for " + key);
    }
    writer.commit();
    return maxKey;
  }

  @Test
  void emptyCommitsAndWideRevisionPairInUtf8MetadataAfterColdReopen() throws Exception {
    final var path = directory.resolve("bytes");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = db.beginResourceSession("res"); var w = session.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":[1]}"));
        for (int rev = 2; rev <= 63; rev++) {
          w.commit();
        }
        w.moveTo(3);
        w.setNumberValue(64);
        w.commit();
        w.moveTo(3);
        w.setNumberValue(65);
        w.commit();
        for (final long limit : new long[] {3, Long.MAX_VALUE}) {
          final var bytes = new ByteArrayOutputStream();
          JsonSerializer.newBuilder(session, bytes).maxLevel(limit).withMetaData(true).build().call();
          final var root = new JSONObject(bytes.toString(StandardCharsets.UTF_8));
          final var array = root.getJSONArray("value").getJSONObject(0);
          assertEquals(1, array.getJSONObject("metadata").getInt("lastModifiedRevision"));
          final var number = array.getJSONArray("value").getJSONObject(0).getJSONObject("metadata");
          assertEquals(65, number.getInt("lastModifiedRevision"));
          assertEquals(64, number.getInt("previousRevision"));
        }
      }
    }
    Databases.clearGlobalCaches();
    try (var db = Databases.openJsonDatabase(path);
        var session = db.beginResourceSession("res");
        var widened = session.beginNodeReadOnlyTrx(64);
        var latest = session.beginNodeReadOnlyTrx()) {
      check(widened, 3, 64, 1);
      check(latest, 2, 1, -1);
      check(latest, 3, 65, 64);
      final var bytes = new ByteArrayOutputStream();
      JsonSerializer.newBuilder(session, bytes).withMetaData(true).build().call();
      final var number = new JSONObject(bytes.toString(StandardCharsets.UTF_8)).getJSONArray("value")
                                                                               .getJSONObject(0)
                                                                               .getJSONArray("value")
                                                                               .getJSONObject(0)
                                                                               .getJSONObject("metadata");
      assertEquals(65, number.getInt("lastModifiedRevision"));
      assertEquals(64, number.getInt("previousRevision"));
    }
  }
}
