package io.sirix.query.json;

import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * QRY-801 (spec/QRY-query-execution.md): what the JSON collection does with the resource session it
 * opens to ask its store's implicit-revision resolver, when the answer is a refusal or the empty
 * revision 0 and so no document is read through that session.
 *
 * <p>
 * The oracle is QRY-801's ownership rule, which defers to
 * {@link Database#beginResourceSession(String)}: the database hands out one session per resource and
 * owns its lifetime, so a lookup that reads no document through it releases nothing.
 * The wrong behaviour these tests reject is closing that shared session - a borrower that already
 * holds it, whether it is reading through it or has not begun its transaction yet, loses a session
 * it is entitled to use - plus opening a reader for a revision known to hold no document.
 * </p>
 */
class JsonCollectionQueryRegressionTest {
  private static final String SEED = "{\"value\":\"seed\"}";

  @TempDir
  Path directory;

  /**
   * A resolver that refuses - a REST snapshot whose pin is gone - propagates its refusal unchanged
   * and leaves the session it was asked about open and usable, whether or not another reader holds
   * a transaction on it.
   */
  @ParameterizedTest
  @CsvSource({"document, false", "document, true", "singleDocument, false", "singleDocument, true",
      "documents, false", "documents, true"})
  void aRefusingResolverKeepsTheBorrowedResourceSessionUsable(final String selection, final boolean inUse) {
    final IllegalStateException refusal = new IllegalStateException("pin is gone");
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicJsonDBStore refusing = BasicJsonDBStore.newBuilder()
                                                          .location(directory)
                                                          .implicitRevisions((database, resource, session) -> {
                                                            throw refusal;
                                                          })
                                                          .build()) {
      final Database<JsonResourceSession> database = seed(store);
      final JsonDBCollection collection = new JsonDBCollectionImpl("collection", database, refusing);
      final JsonResourceSession session = database.beginResourceSession("resource1");
      assertEquals(0, session.activeTrxCount(), "the premise: nothing reads through the session yet");
      final JsonDBItem explicit = inUse
          ? collection.getDocument("resource1", 1)
          : null;

      assertSame(refusal, assertThrows(RuntimeException.class, select(collection, selection)));

      if (inUse) {
        assertEquals("seed", valueOf(explicit), "the other reader keeps reading");
        assertEquals(1, session.activeTrxCount(), "the refusal retains no reader of its own");
      } else {
        assertEquals(0, session.activeTrxCount(), "the refusal retains no reader of its own");
      }
      assertBorrowedSessionIsUsable(database, session);
      assertEquals("seed", valueOf(collection.getDocument("resource1", 1)), "the resource stays selectable");
    }
  }

  /**
   * The empty revision 0 answers no document and leaves the session opened for that answer open and
   * usable, whether or not another reader holds a transaction on it.
   */
  @ParameterizedTest
  @CsvSource({"document, false", "document, true", "singleDocument, false", "singleDocument, true",
      "documents, false", "documents, true"})
  void anEmptyRevisionKeepsTheBorrowedResourceSessionUsable(final String selection, final boolean inUse) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicJsonDBStore empty = BasicJsonDBStore.newBuilder()
                                                       .location(directory)
                                                       .implicitRevisions((database, resource, session) -> 0)
                                                       .build()) {
      final Database<JsonResourceSession> database = seed(store);
      final JsonDBCollection collection = new JsonDBCollectionImpl("collection", database, empty);
      final JsonResourceSession session = database.beginResourceSession("resource1");
      assertEquals(0, session.activeTrxCount(), "the premise: nothing reads through the session yet");
      final JsonDBItem explicit = inUse
          ? collection.getDocument("resource1", 1)
          : null;

      assertNull(select(collection, selection).get(), "the empty revision held no document");

      if (inUse) {
        assertEquals("seed", valueOf(explicit), "the other reader keeps reading");
        assertEquals(1, session.activeTrxCount(), "the empty answer retains no reader of its own");
      } else {
        assertEquals(0, session.activeTrxCount(), "the empty answer retains no reader of its own");
      }
      assertBorrowedSessionIsUsable(database, session);
      assertEquals("seed", valueOf(collection.getDocument("resource1", 1)), "the resource stays selectable");
    }
  }

  /** The empty revision is answered without opening a reader for the revision it names. */
  @Test
  void anEmptyRevisionOpensNoReaderForIt() {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicJsonDBStore empty = BasicJsonDBStore.newBuilder()
                                                      .location(directory)
                                                      .implicitRevisions((database, resource, session) -> 0)
                                                      .build()) {
      final Database<JsonResourceSession> database = seed(store);
      final JsonResourceSession session = database.beginResourceSession("resource1");
      final JsonResourceSession watched = mock(JsonResourceSession.class, delegatesTo(session));
      @SuppressWarnings("unchecked")
      final Database<JsonResourceSession> boundary = mock(Database.class, delegatesTo(database));
      doReturn(watched).when(boundary).beginResourceSession("resource1");
      final JsonDBCollection collection = new JsonDBCollectionImpl("collection", boundary, empty);

      assertNull(collection.getDocument("resource1"), "the empty revision held no document");

      verify(watched, never()).beginNodeReadOnlyTrx(anyInt());
      assertBorrowedSessionIsUsable(database, session);
    }
  }

  /**
   * The session a borrower holds is still the database's session for the resource and still reads
   * the committed document through a transaction begun after the lookup read nothing through it.
   */
  private static void assertBorrowedSessionIsUsable(final Database<JsonResourceSession> database,
      final JsonResourceSession session) {
    assertFalse(session.isClosed(), "the session the lookup borrowed stays open");
    assertSame(session, database.beginResourceSession("resource1"), "and stays the database's session");
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
      assertTrue(reader.moveToFirstChild(), "the seed document's object");
      assertTrue(reader.moveToFirstChild(), "the seed object's field");
      assertEquals("value", reader.getName().getLocalName(), "the seed's only field");
      assertEquals("seed", reader.getValue(), "the borrowed session still reads the document");
    }
  }

  /** One resource, one committed revision holding {@link #SEED}. */
  private Database<JsonResourceSession> seed(final BasicJsonDBStore store) {
    final JsonDBCollection collection = store.create("collection");
    collection.add("resource1", JsonShredder.createStringReader(SEED)).getTrx().close();
    return collection.getDatabase();
  }

  /** The three collection routes that resolve a revision the selection does not name. */
  private static Selection select(final JsonDBCollection collection, final String selection) {
    return switch (selection) {
      case "document" -> () -> collection.getDocument("resource1");
      case "singleDocument" -> collection::getDocument;
      case "documents" -> () -> {
        try (final var documents = collection.getDocuments()) {
          return documents.next();
        }
      };
      default -> throw new AssertionError(selection);
    };
  }

  /**
   * The seed document's field value, read through the item's own transaction. A named primitive is
   * one fused node, so the field and its value are reached in a single step from the object.
   */
  private static String valueOf(final JsonDBItem item) {
    final JsonNodeReadOnlyTrx reader = item.getTrx();
    assertTrue(reader.moveTo(item.getNodeKey()), "the item's own node");
    assertTrue(reader.moveToFirstChild(), "the seed object's field");
    assertEquals("value", reader.getName().getLocalName(), "the seed's only field");
    return reader.getValue();
  }

  private interface Selection extends Executable {
    JsonDBItem get();

    @Override
    default void execute() {
      get();
    }
  }
}
