/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import com.google.gson.JsonArray;
import com.google.gson.JsonParser;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.xml.TextNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.StringCompressionType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

  @Test
  @Disabled("LOSS-SEARCH.md finding 9: one Deflater and one Inflater without a lock serve the whole process")
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void compressedTextsOfTwoResourcesAreWrittenSideBySide() {
    final int texts = 3_000;
    final File store = new File(path.getParentFile(), "xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(store.toPath()));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store.toPath())) {
      final List<String> names = List.of("one", "two");
      for (final String name : names) {
        database.createResource(ResourceConfiguration.newBuilder(name).useTextCompression(true).build());
      }
      final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
      final List<Thread> writers = names.stream().map(name -> Thread.ofPlatform().daemon().start(() -> {
        try (XmlResourceSession session = database.beginResourceSession(name); XmlNodeTrx trx = session.beginNodeTrx()) {
          trx.insertElementAsFirstChild(new QNm("root"));
          for (int text = 0; text < texts; text++) {
            trx.moveTo(1);
            trx.insertElementAsFirstChild(new QNm("item")).insertTextAsFirstChild(text(name, text));
          }
          trx.commit();
        } catch (final Throwable e) {
          failures.add(e);
        }
      })).toList();
      for (final Thread writer : writers) {
        join(writer);
      }
      assertEquals(List.of(), failures);
      // No cache, no writer, and another decoder than the one of the store: this is what is stored.
      Databases.clearGlobalCaches();
      final List<String> wrong = new ArrayList<>();
      for (final String name : names) {
        try (XmlResourceSession session = database.beginResourceSession(name);
             XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
          for (int text = 0; text < texts; text++) {
            final TextNode node = trx.getStorageEngineReader().getRecord(3 + 2L * text, IndexType.DOCUMENT, -1);
            final byte[] stored = node.getRawValueWithoutDecompression();
            if (!text(name, text).equals(node.isCompressed()
                ? inflated(stored)
                : new String(stored, StandardCharsets.UTF_8))) {
              wrong.add(name + ' ' + text);
            }
          }
        }
      }
      assertEquals(List.of(), wrong, "texts that are stored with another content");
    }
  }

  /** The text, or as much of it as is there. */
  private static String inflated(final byte[] compressed) {
    final byte[] text = new byte[1 << 16];
    try (Inflater inflater = new Inflater()) {
      inflater.setInput(compressed);
      return new String(text, 0, inflater.inflate(text), StandardCharsets.UTF_8);
    } catch (final DataFormatException e) {
      return e.toString();
    }
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 9: one Deflater and one Inflater without a lock serve the whole process")
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void compressedTextsAreReadSideBySide() {
    final int texts = 3_000;
    final File store = new File(path.getParentFile(), "xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(store.toPath()));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store.toPath())) {
      database.createResource(ResourceConfiguration.newBuilder("one").useTextCompression(true).build());
      try (XmlResourceSession session = database.beginResourceSession("one")) {
        try (XmlNodeTrx trx = session.beginNodeTrx()) {
          trx.insertElementAsFirstChild(new QNm("root"));
          for (int text = 0; text < texts; text++) {
            trx.moveTo(1);
            trx.insertElementAsFirstChild(new QNm("item")).insertTextAsFirstChild(text("one", text));
          }
          trx.commit();
        }
        final List<Object> faults = Collections.synchronizedList(new ArrayList<>());
        final List<Thread> readers = IntStream.range(0, 4).mapToObj(_ -> Thread.ofPlatform().daemon().start(() -> {
          try (XmlNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
            for (int reading = 0; reading < 20 * texts && faults.isEmpty(); reading++) {
              final int text = reading % texts;
              trx.moveTo(3 + 2L * text);
              if (!text("one", text).equals(trx.getValue())) {
                faults.add(text);
              }
            }
          } catch (final RuntimeException e) {
            faults.add(e);
          }
        })).toList();
        readers.forEach(LossSearchFindingsTest::join);
        assertEquals(0, faults.size(), "texts read with another content, or not read at all");
      }
    }
  }

  private static String text(final String name, final int number) {
    return (name + ' ' + number + ' ').repeat(3 + number % 20);
  }

  private static void join(final Thread thread) {
    try {
      thread.join();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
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

  @Test
  @Disabled("LOSS-SEARCH.md finding 6: an array removed from the records of a projection keeps its row")
  void aRemovedItemOfTheRecordArrayHasNoRow() {
    removeTheSecondItem("[1]");
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 6: the removal of an array with a record in it cannot be committed")
  void anItemWithAnObjectInItCanBeRemoved() {
    removeTheSecondItem("[{\"id\":5}]");
  }

  private void removeTheSecondItem(final String item) {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"id\":1}," + item + "]"),
            JsonNodeTrx.Commit.NO);
        trx.moveToDocumentRoot();
        final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
            List.of(Path.parse("/[]/id", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(projection), trx);
        trx.commit();
        trx.moveTo(1);
        trx.moveToLastChild();
        trx.remove().commit();
      }
      assertEquals(2, rowsOfFirstProjection(session, 1), "one row for the object and one for the array");
      assertEquals(1, rowsOfFirstProjection(session, 2), "the array is gone");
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

  @Test
  @Disabled("LOSS-SEARCH.md finding 10: a bulk import after the first commit records that nothing changed")
  void aBulkImportIntoAnEmptyDocumentIsInTheChangesOfItsRevision() {
    withSession(settings().hashType(HashType.NONE), session -> {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.commit();
        ParallelBulkJsonImporter.assemble(writer, new StringReader("[1,2]"));
        writer.commit();
      }
      final JsonArray computed = JsonParser.parseString(new BasicJsonDiff("database").generateDiff(session, 1, 2))
                                           .getAsJsonObject()
                                           .getAsJsonArray("diffs");
      assertEquals(1, computed.size(), "the array is new in revision 2");
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(2)) {
        assertEquals(1, reader.getUpdateOperations().size(), "the same from the change file of the commit");
      }
    });
  }

  @Test
  @Disabled("LOSS-SEARCH.md finding 11: a column reader takes the header of an FSST value for its first symbol")
  void aCompressedTextReadsTheSameForAColumnScan() {
    withSession(settings().stringCompressionType(StringCompressionType.FSST), session -> {
      final StringBuilder json = new StringBuilder("[");
      for (int i = 0; i < 200; i++) {
        json.append(i == 0
            ? ""
            : ",").append("{\"page\":\"https://www.example.org/catalogue/products/article-number-").append(1_000 + i)
            .append("/description-and-technical-data.html\"}");
      }
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json + "]"), JsonNodeTrx.Commit.NO).commit();
      }
      try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(1)) {
        final KeyValueLeafPage page = (KeyValueLeafPage) trx.getStorageEngineReader()
                                                            .getRecordPage(new IndexLogKey(IndexType.DOCUMENT, 0, 0, 1))
                                                            .page();
        assertTrue(trx.moveTo(3));
        assertTrue(page.isFusedObjectNamedStringValueCompressed(3));
        assertEquals(trx.getValue(), new String(page.readFusedObjectNamedStringBytes(3), StandardCharsets.UTF_8));
      }
    });
  }
}
