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
 * The oracle is QRY-801's ownership rule: an answer of no document must not retain the session the
 * lookup opened when no other reader holds an open transaction on it, and must not close one that
 * is still in use, because the database hands out one session per resource. {@code activeTrxCount}
 * is the session's own in-use signal. The wrong behaviours these tests reject are the two sides of
 * that rule - closing a session an explicit selection still reads through, and keeping one nobody
 * reads through - plus opening a reader for a revision known to hold no document.
 * </p>
 */
class JsonCollectionQueryRegressionTest {
  private static final String SEED = "{\"value\":\"seed\"}";

  @TempDir
  Path directory;

  /**
   * A resolver that refuses - a REST snapshot whose pin is gone - propagates its refusal unchanged
   * and releases the session it was asked about, unless another reader holds a transaction on it.
   */
  @ParameterizedTest
  @CsvSource({"document, false", "document, true", "singleDocument, false", "singleDocument, true",
      "documents, false", "documents, true"})
  void aRefusingResolverReleasesOnlyAnUnusedResourceSession(final String selection, final boolean inUse) {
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
        assertFalse(session.isClosed(), "a session another reader holds must survive a refusal");
        assertEquals("seed", valueOf(explicit), "the other reader keeps reading");
        assertEquals(1, session.activeTrxCount(), "the refusal retains no reader of its own");
      } else {
        assertTrue(session.isClosed(), "the refused selection releases the session nobody else uses");
      }
      assertEquals("seed", valueOf(collection.getDocument("resource1", 1)), "the resource stays selectable");
    }
  }

  /**
   * The empty revision 0 answers no document, and releases the session opened for that answer only
   * when this lookup was its only user.
   */
  @ParameterizedTest
  @CsvSource({"document, false", "document, true", "singleDocument, false", "singleDocument, true",
      "documents, false", "documents, true"})
  void anEmptyRevisionReleasesOnlyAnUnusedResourceSession(final String selection, final boolean inUse) {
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
        assertFalse(session.isClosed(), "a session another reader holds must survive an empty answer");
        assertEquals("seed", valueOf(explicit), "the other reader keeps reading");
        assertEquals(1, session.activeTrxCount(), "the empty answer retains no reader of its own");
      } else {
        assertTrue(session.isClosed(), "an empty answer releases the session nobody else uses");
      }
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
      assertTrue(session.isClosed(), "an empty answer releases the session nobody else uses");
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
