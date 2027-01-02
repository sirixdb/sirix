package io.sirix.query.json;

import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.serialize.JsonSerializer;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

class JsonCollectionRootTest {
  private static final Instant FIRST = Instant.parse("2026-01-01T00:00:00Z");
  @TempDir
  Path directory;

  @Test
  void everyRootUsesTheFactoryAndTransfersOnlyReturnedReaders() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("root")
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .customCommitTimestamps(true)
                                             .build());
      final var collection = new JsonDBCollectionImpl("root", db);
      try (final var session = db.beginResourceSession("root")) {
        final List<Supplier<JsonDBItem>> readers =
            List.of(collection::getDocument, () -> collection.getDocument("root"), () -> collection.getDocument(-1),
                () -> collection.getDocument("root", -1), () -> collection.getDocument(FIRST),
                () -> collection.getDocument("root", FIRST));
        assertEmptyReaders(collection, session, readers);
        final List<String> kinds = List.of("string", "integer", "decimal", "true", "false", "null", "object", "array");
        int revision = 0;
        for (final String kind : kinds) {
          try (final var writer = session.beginNodeTrx()) {
            writer.moveToDocumentRoot();
            if (writer.moveToFirstChild()) {
              writer.remove();
              writer.moveToDocumentRoot();
            }
            switch (kind) {
              case "string" -> writer.insertStringValueAsFirstChild("text");
              case "integer" -> writer.insertNumberValueAsFirstChild(new BigInteger("123456789012345678901234567890"));
              case "decimal" -> writer.insertNumberValueAsFirstChild(new BigDecimal("0.12345678901234567890123456789"));
              case "true", "false" -> writer.insertBooleanValueAsFirstChild(Boolean.parseBoolean(kind));
              case "null" -> writer.insertNullValueAsFirstChild();
              default -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(kind.equals("object")
                  ? "{}"
                  : "[]"), JsonNodeTrx.Commit.NO);
            }
            writer.commit(null, FIRST.plusSeconds(revision++));
          }
          final int currentRevision = revision;
          final List<Supplier<JsonDBItem>> currentReaders =
              List.of(collection::getDocument, () -> collection.getDocument("root"),
                  () -> collection.getDocument(currentRevision), () -> collection.getDocument("root", currentRevision),
                  () -> collection.getDocument(FIRST.plusSeconds(currentRevision - 1)),
                  () -> collection.getDocument("root", FIRST.plusSeconds(currentRevision - 1)));
          for (final var reader : currentReaders) {
            final int baseline = session.activeTrxCount();
            final var item = reader.get();
            assertNotNull(item, kind);
            assertSame(collection, item.getCollection());
            assertEquals(currentRevision, item.getTrx().getRevisionNumber());
            assertFalse(item.getTrx().isClosed());
            assertEquals(baseline + 1, session.activeTrxCount());
            item.getTrx().close();
            assertEquals(baseline, session.activeTrxCount());
          }
          final int baseline = session.activeTrxCount();
          final JsonDBItem item;
          try (final var stream = collection.getDocuments()) {
            item = stream.next();
            assertNotNull(item, kind);
            assertNull(stream.next());
          }
          assertFalse(item.getTrx().isClosed());
          assertEquals(baseline + 1, session.activeTrxCount());
          item.getTrx().close();
          assertEquals(baseline, session.activeTrxCount());
        }
        try (final var writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.remove();
          writer.commit(null, FIRST.plusSeconds(revision));
        }
        assertEmptyReaders(collection, session, List.of(collection::getDocument, () -> collection.getDocument("root")));
      }
    }
  }

  /**
   * An import whose write fails releases its session, with the readers borrowed before it. Once the
   * write is committed nothing can fail any more: the import answers nothing and opens no reader, and
   * QRY-801 leaves the session and its readers open.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void failedImportsKeepTheSessionOnceTheirWriteIsCommitted(final boolean afterCommit) throws Exception {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final Database<JsonResourceSession> database = store.create("db").getDatabase();
      database.createResource(ResourceConfiguration.newBuilder("root").build());
      final JsonResourceSession session = database.beginResourceSession("root");
      final var retainedReader = session.beginNodeReadOnlyTrx();
      final JsonResourceSession failingSession = mock(JsonResourceSession.class, delegatesTo(session));
      @SuppressWarnings("unchecked")
      final Database<JsonResourceSession> boundary = mock(Database.class, delegatesTo(database));
      doReturn(failingSession).when(boundary).beginResourceSession("root");
      final IllegalStateException failure = new IllegalStateException("transaction unavailable");
      if (afterCommit) {
        doThrow(failure).when(failingSession).beginNodeReadOnlyTrx();
      } else {
        // An import into a resource that exists is one transaction, without intermediate commits (TXN-407).
        doThrow(failure).when(failingSession).beginNodeTrx(anyInt(), eq(AfterCommitState.KEEP_OPEN_ASYNC_FLUSH));
      }
      final JsonDBCollection collection = new JsonDBCollectionImpl("db", boundary, store);
      try (final JsonReader reader = JsonShredder.createStringReader("{\"v\":2}")) {
        final ArrayObject defaults = new ArrayObject(new QNm[0], new Sequence[0]);
        if (afterCommit) {
          collection.importResource("root", reader, defaults);
        } else {
          assertSame(failure,
              assertThrows(RuntimeException.class, () -> collection.importResource("root", reader, defaults)));
        }
      }
      assertEquals(!afterCommit, session.isClosed());
      assertEquals(!afterCommit, retainedReader.isClosed());
      if (afterCommit) {
        assertEquals(1, session.activeTrxCount(), "only the reader borrowed before the import is open");
        assertSame(session, database.beginResourceSession("root"));
      }
      try (final JsonResourceSession reopened = database.beginResourceSession("root")) {
        assertEquals(afterCommit
            ? 1
            : 0, reopened.getMostRecentRevisionNumber());
        if (afterCommit) {
          final ByteArrayOutputStream output = new ByteArrayOutputStream();
          JsonSerializer.newBuilder(reopened, output).build().call();
          assertEquals("{\"v\":2}", output.toString(StandardCharsets.UTF_8));
        }
      }
    }
  }

  /**
   * An answer of no document transfers no reader and leaves the session it was asked through open:
   * QRY-801 leaves the shared session to the database handle that owns it, so the borrower holding it
   * here keeps reading and writing through it afterwards.
   */
  private static void assertEmptyReaders(final JsonDBCollection collection, final JsonResourceSession session,
      final List<Supplier<JsonDBItem>> readers) {
    final int baseline = session.activeTrxCount();
    for (final var reader : readers) {
      assertNull(reader.get());
      assertEquals(baseline, session.activeTrxCount());
      assertFalse(session.isClosed());
    }
    try (final var stream = collection.getDocuments()) {
      assertNull(stream.next());
    }
    assertEquals(baseline, session.activeTrxCount());
    assertFalse(session.isClosed());
  }
}
