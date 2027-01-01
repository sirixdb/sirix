package io.sirix.index;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404 for the index definitions, which lie in files named after the revision that wrote them: a
 * revision that takes a removed number has the definitions of the history that exists, in the
 * process that truncated and in one that opens the store later.
 */
final class IndexCatalogueAfterTruncationTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @BeforeEach
  @AfterEach
  void forgetEverything() {
    Databases.clearGlobalCaches();
  }

  @Test
  @Verifies("TXN-404")
  void aReissuedRevisionWithoutAnIndexHasNone() {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("db"))));
    try (Database<JsonResourceSession> database = open()) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        commit(session, "[1]", false);
        commit(session, "2", true);
        assertEquals(1, definitions(session, 2));
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.truncateTo(1);
        }
        assertEquals(0, definitions(session, 1));
        commit(session, "3", false);
        assertEquals(0, definitions(session, 2), "in the process that truncated");
      }
    }
    forgetEverything();
    try (Database<JsonResourceSession> database = open();
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertEquals(0, definitions(session, 2), "in a process that opens the store later");
      commit(session, "4", false);
      assertEquals(0, definitions(session, 3), "after another commit");
    }
  }

  private Database<JsonResourceSession> open() {
    return Databases.openJsonDatabase(directory.resolve("db"));
  }

  private static int definitions(final JsonResourceSession session, final int revision) {
    return session.getRtxIndexController(revision).getIndexes().getIndexDefs().size();
  }

  private static void commit(final JsonResourceSession session, final String json, final boolean withIndex) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      if (writer.moveToFirstChild()) {
        writer.insertNumberValueAsFirstChild(Integer.parseInt(json));
      } else {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      }
      if (withIndex) {
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON)), writer);
      }
      writer.commit();
    }
  }
}
