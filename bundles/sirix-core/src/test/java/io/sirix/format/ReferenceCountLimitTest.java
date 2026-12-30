package io.sirix.format;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-502 in whole stores: a path or a name with more than 2^31 - 1 nodes stays readable and is
 * counted exactly. Two billion values are not stored: the count is set to the limit and one value
 * is added.
 */
@Verifies("FMT-502")
final class ReferenceCountLimitTest {

  private static final int I32_LIMIT = Integer.MAX_VALUE;

  @TempDir
  Path temporary;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("JSON: the value behind the 2^31 - 1st of a path and a name is counted, also after a reopen")
  void jsonCountsPassTheOldLimit() {
    final Path database = temporary.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(new ResourceConfiguration.Builder("counts").build());
      try (final JsonResourceSession session = db.beginResourceSession("counts");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"n\":1}]"), JsonNodeTrx.Commit.NO);
        final long recordKey = moveToFirstMember(writer);
        final long path = writer.getPathNodeKey();
        final int name = writer.getNameKey();
        final StorageEngineWriter storage = writer.getStorageEngineWriter();
        final PathNode node = storage.prepareRecordForModification(path, IndexType.PATH_SUMMARY, 0);
        node.setReferenceCount(I32_LIMIT);
        storage.addNameCount(name, I32_LIMIT - 1, NodeKind.OBJECT_NAMED_NUMBER);
        writer.commit();
        assertTrue(writer.moveTo(recordKey));
      }
    }
    final long added;
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession("counts")) {
      assertCounts(session, I32_LIMIT);
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"n\":2}"));
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        added = writer.getNodeKey();
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession("counts")) {
      assertCounts(session, I32_LIMIT + 1L);
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(writer.moveTo(added));
        writer.remove();
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession("counts")) {
      assertCounts(session, I32_LIMIT);
    }
  }

  private static long moveToFirstMember(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    assertTrue(reader.moveToFirstChild(), "the array");
    assertTrue(reader.moveToFirstChild(), "the object");
    assertTrue(reader.moveToFirstChild(), "the member");
    return reader.getNodeKey();
  }

  private static void assertCounts(final JsonResourceSession session, final long expected) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
        final PathSummaryReader summary = session.openPathSummary()) {
      moveToFirstMember(reader);
      assertEquals(expected, summary.getPathNodeForPathNodeKey(reader.getPathNodeKey()).getReferences(), "path");
      assertTrue(summary.moveTo(reader.getPathNodeKey()));
      assertEquals(expected, summary.getReferences(), "path, at the cursor");
      assertEquals(expected,
          reader.getStorageEngineReader().getNameCount(reader.getNameKey(), NodeKind.OBJECT_NAMED_NUMBER), "name");
    }
  }

  @Test
  @DisplayName("XML: the element behind the 2^31 - 1st of a path and a name is counted, also after a reopen")
  void xmlCountsPassTheOldLimit() {
    final Path database = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(database));
    try (final Database<XmlResourceSession> db = Databases.openXmlDatabase(database)) {
      db.createResource(new ResourceConfiguration.Builder("counts").build());
      try (final XmlResourceSession session = db.beginResourceSession("counts");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("r"));
        writer.insertElementAsFirstChild(new QNm("n"));
        final PathNode node = writer.getStorageEngineWriter()
                                    .prepareRecordForModification(writer.getPathNodeKey(), IndexType.PATH_SUMMARY, 0);
        node.setReferenceCount(I32_LIMIT);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> db = Databases.openXmlDatabase(database);
        final XmlResourceSession session = db.beginResourceSession("counts")) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertElementAsFirstChild(new QNm("n"));
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> db = Databases.openXmlDatabase(database);
        final XmlResourceSession session = db.beginResourceSession("counts");
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
        final PathSummaryReader summary = session.openPathSummary()) {
      reader.moveToDocumentRoot();
      reader.moveToFirstChild();
      reader.moveToFirstChild();
      assertTrue(summary.moveTo(reader.getPathNodeKey()));
      assertEquals(I32_LIMIT + 1L, summary.getReferences());
      assertEquals(2, reader.getNameCount("n", NodeKind.ELEMENT));
    }
  }
}
