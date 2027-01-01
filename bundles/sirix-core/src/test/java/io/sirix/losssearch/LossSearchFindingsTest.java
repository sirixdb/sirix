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
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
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
}
