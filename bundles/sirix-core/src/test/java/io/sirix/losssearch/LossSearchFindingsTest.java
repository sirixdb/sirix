/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * The shortest histories that show what the search for lost or wrong data found. Each test states
 * what the specification asks for and is disabled until the store does it; see
 * {@code LOSS-SEARCH.md}.
 */
final class LossSearchFindingsTest {

  @TempDir
  File directory;
  private File path;

  @BeforeEach
  void createDatabase() {
    path = new File(directory, "database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path.toPath()));
  }

  private void withSession(final ResourceConfiguration.Builder settings, final Consumer<JsonResourceSession> history) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path.toPath())) {
      database.createResource(settings.build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        history.accept(session);
      }
    }
  }

  private static ResourceConfiguration.Builder settings() {
    return ResourceConfiguration.newBuilder("resource");
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 1: a commit without a message stores the message of an older commit")
  void aCommitWithoutAMessageHasNone() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertArrayAsFirstChild().commit("first");
        trx.insertNullValueAsFirstChild().commit();
      }
      assertEquals(Optional.empty(), session.getHistory(2, 2).getFirst().getCommitMessage());
    });
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 2: a compressed XML text too long for its page cannot be read after the commit")
  void aLongCompressedXmlTextIsReadable() {
    final File store = new File(directory, "xml");
    // Letters without a pattern, so that the compressed form is long as well.
    final String text = new Random(1).ints(5_000, 'a', 'z' + 1)
                                     .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                                     .toString();
    Databases.createXmlDatabase(new DatabaseConfiguration(store.toPath()));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store.toPath())) {
      database.createResource(settings().useTextCompression(true).build());
      try (XmlResourceSession session = database.beginResourceSession("resource")) {
        try (XmlNodeTrx trx = session.beginNodeTrx()) {
          trx.insertElementAsFirstChild(new QNm("a")).insertTextAsFirstChild(text).commit();
        }
        try (XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
          trx.moveToFirstChild();
          trx.moveToFirstChild();
          assertEquals(text, trx.getValue());
        }
      }
    }
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 3: the commit refuses an insert made after a projection index over long strings")
  void aTransactionThatCreatesAProjectionAndThenInsertsCanCommit() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"s\":\"" + "x".repeat(600) + "\"}]"),
            JsonNodeTrx.Commit.NO);
        trx.moveToDocumentRoot();
        final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
            List.of(Path.parse("/[]/s", PathParser.Type.JSON)), List.of(Type.STR), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(projection), trx);
        trx.moveToDocumentRoot();
        trx.moveToFirstChild();
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"s\":\"y\"}"), JsonNodeTrx.Commit.NO);
        trx.commit();
      }
      assertEquals(1, session.getMostRecentRevisionNumber());
    });
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 4: a text that is merged away keeps its entry in the value index")
  void aTextMergedAwayLeavesTheValueIndex() {
    final File store = new File(directory, "xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(store.toPath()));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store.toPath())) {
      database.createResource(settings().build());
      try (XmlResourceSession session = database.beginResourceSession("resource");
           XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<a>x<b/>y</a>"), XmlNodeTrx.Commit.No);
        trx.moveToDocumentRoot();
        final IndexDef values = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.XML);
        session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(values), trx);
        trx.moveTo(3);
        trx.remove();
        trx.commit();
        int entries = 0;
        for (final Iterator<NodeReferences> found = session.getRtxIndexController(1)
                                                           .openCASIndex(trx.getStorageEngineReader(), values,
                                                               (CASFilter) null); found.hasNext(); found.next()) {
          entries++;
        }
        assertEquals(1, entries, "the document holds one text, xy");
      }
    }
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 5: a path summary answers for a revision number that was given out again")
  void aRevisionNumberGivenOutAgainHasItsOwnPathSummary() {
    withSession(settings().storeDiffs(true), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertObjectAsFirstChild().commit();
      }
      addMember(session, "old");
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.truncateTo(1);
      }
      addMember(session, "new");
      try (PathSummaryReader paths = session.openPathSummary(2)) {
        paths.moveToFirstChild();
        assertEquals("/new", paths.getPath().toString());
      }
    });
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 7: a pooled reader of a truncated revision ends the writer after a commit")
  void aWriterGoesOnAfterItReachesATruncatedRevisionNumber() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertObjectAsFirstChild().commit();
      }
      addMember(session, "old1");
      addMember(session, "old2");
    });
    // A session opened on a stored resource keeps a pool of readers.
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path.toPath());
         JsonResourceSession session = database.beginResourceSession("resource")) {
      session.openPathSummary(2).close();
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.truncateTo(1);
      }
      Databases.clearGlobalCaches(); // keeps finding 5 out of this history
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        for (int member = 1; member <= 3; member++) {
          trx.moveTo(1);
          trx.insertObjectRecordAsFirstChild("new" + member, new StringValue("value")).commit();
        }
      }
      assertEquals(4, session.getMostRecentRevisionNumber());
    }
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 8: a name that gets the key of a removed one changes neither hash nor diff")
  void aRenameToANameWithTheSameHashCodeIsADifference() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"AaBB\":28}"), JsonNodeTrx.Commit.NO).commit();
        trx.moveTo(2);
        final long before = trx.getHash();
        trx.setObjectKeyName("BBBB").commit();
        trx.moveTo(2);
        assertEquals("BBBB", trx.getName().getLocalName());
        assertNotEquals(before, trx.getHash(), "TXN-909 clause 4");
        assertTrue(new BasicJsonDiff("database").generateDiff(session, 1, 2).contains("BBBB"), "JAPI-306");
      }
    });
  }

  private static void addMember(final JsonResourceSession session, final String name) {
    try (JsonNodeTrx trx = session.beginNodeTrx()) {
      trx.moveTo(1);
      trx.insertObjectRecordAsFirstChild(name, new StringValue("value")).commit();
    }
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 6: an array put among the records after the projection was built gets no row")
  void everyItemOfTheRecordArrayHasARow() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"id\":1},[1]]"), JsonNodeTrx.Commit.NO);
        trx.moveToDocumentRoot();
        final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
            List.of(Path.parse("/[]/id", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(projection), trx);
        trx.commit();
        trx.moveTo(1);
        trx.insertSubtreeAsLastChild(JsonShredder.createStringReader("[2]"), JsonNodeTrx.Commit.NO).commit();
      }
      assertEquals(2, rowsOfFirstProjection(session, 1), "one row for the object and one for the array");
      assertEquals(3, rowsOfFirstProjection(session, 2), "and one for the second array");
    });
  }

  private static long rowsOfFirstProjection(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader reader = trx.getStorageEngineReader();
      final int groups =
          ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, 0)).rowGroupCount();
      long rows = 0;
      for (int group = 1; group <= groups; group++) {
        rows += ProjectionIndexRowGroupPage.deserialize(
            ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, 0, group)).getRowCount();
      }
      return rows;
    }
  }
}
