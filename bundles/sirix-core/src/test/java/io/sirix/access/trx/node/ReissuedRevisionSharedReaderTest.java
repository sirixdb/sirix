package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-404 for the readers a session keeps for each thread and revision. */
final class ReissuedRevisionSharedReaderTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @AfterEach
  void forgetEverything() {
    Databases.clearGlobalCaches();
  }

  @Test
  @Verifies("TXN-404")
  void theReaderOfARemovedRevisionDoesNotServeTheOneThatTakesItsNumber() {
    final Path path = directory.resolve("db");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        insertFirst(session, "[1]");
        insertFirst(session, "[\"removed\"]");
        final JsonNodeReadOnlyTrx removed = session.getOrCreateSharedReadOnlyTrx(2);
        assertEquals("removed", firstItem(removed));
        assertSame(removed, session.getOrCreateSharedReadOnlyTrx(2));

        // It holds revision 2, so the truncation waits for its end; the session still knows the closed one.
        removed.close();
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.truncateTo(1);
        }
        insertFirst(session, "[\"new\"]");

        final JsonNodeReadOnlyTrx reissued = session.getOrCreateSharedReadOnlyTrx(2);
        assertNotSame(removed, reissued);
        assertEquals("new", firstItem(reissued));

        session.closeSharedReadOnlyTrxs(2);
        assertTrue(removed.isClosed());
        assertTrue(reissued.isClosed());
      }
    }
  }

  private static String firstItem(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    assertTrue(reader.moveToFirstChild());
    assertTrue(reader.moveToFirstChild());
    assertTrue(reader.moveToFirstChild());
    return reader.getValue();
  }

  private static void insertFirst(final JsonResourceSession session, final String json) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }
}
