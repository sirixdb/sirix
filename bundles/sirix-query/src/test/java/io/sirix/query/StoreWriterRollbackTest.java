package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * REST-230 at the store: its owner can give up what the queries left open, and a store that is only
 * closed keeps committing it. What counts is what the files hold after the stores are closed.
 */
@Verifies("REST-230")
final class StoreWriterRollbackTest {
  private static final String CHANGE = "replace json value of jn:doc('j','r')[0] with 9";
  private static final String INDEX = "jn:create-name-index(jn:doc('j','r'), 'a')";

  @TempDir
  Path directory;

  @Test
  void aStoreThatIsOnlyClosedCommitsWhatItsQueriesLeftOpen() {
    inStores((json, xml) -> run(json, xml, CHANGE));
    assertEquals(new Saved(2, 9), savedJson());
  }

  @Test
  void writersAreGivenUpAndTheStoreRemainsUsable() {
    final RuntimeException failure = new IllegalStateException("the query failed");
    inStores((json, xml) -> {
      run(json, xml, CHANGE);
      json.rollbackWriters(failure);
      run(json, xml, "insert json 7 into jn:doc('j','r')");
    });
    assertEquals(0, failure.getSuppressed().length);
    assertEquals(new Saved(2, 1), savedJson());
  }

  /** The store forgets the session: a writer opened later is nobody's change to commit. */
  @Test
  void aWriterOpenedAfterwardsByAFunctionIsNotCommitted() {
    inStores((json, xml) -> {
      run(json, xml, CHANGE);
      json.rollbackWriters(new IllegalStateException("the query failed"));
      run(json, xml, INDEX);
    });
    assertEquals(new Saved(1, 1), savedJson());
  }

  @Test
  void aStoreWithoutWritersHasNothingToGiveUp() {
    inStores((json, xml) -> {
      json.rollbackWriters(new IllegalStateException("the query failed"));
      assertThrows(NullPointerException.class, () -> json.rollbackWriters(null));
    });
    assertEquals(new Saved(1, 1), savedJson());
  }

  /**
   * Whatever cannot be released, every other writer is, nothing is committed and no failure is lost.
   */
  @Test
  void aFailureToReleaseIsAttachedAndNeverLeadsToACommit() {
    final RuntimeException failure = new IllegalStateException("the query failed");
    final RuntimeException lookup = new IllegalStateException("no writer to be had");
    final RuntimeException rollback = new IllegalStateException("rollback refused");
    final RuntimeException close = new IllegalStateException("close failed");
    final JsonResourceSession broken = mock(JsonResourceSession.class);
    when(broken.getNodeTrx()).thenThrow(lookup);
    final JsonNodeTrx stubborn = mock(JsonNodeTrx.class);
    when(stubborn.rollback()).thenThrow(rollback);
    doThrow(close).when(stubborn).close();
    final JsonNodeTrx healthy = mock(JsonNodeTrx.class);
    final JsonResourceSession closed = mock(JsonResourceSession.class);
    when(closed.isClosed()).thenReturn(true);

    inStores((json, xml) -> {
      List.of(broken, holding(stubborn), holding(healthy), closed).forEach(json::registerWriteSession);
      json.rollbackWriters(failure);
    });

    assertEquals(3, failure.getSuppressed().length);
    final List<Throwable> attached = List.of(failure.getSuppressed());
    assertEquals(List.of(rollback, close), attached.stream().filter(cause -> cause != lookup).toList());
    for (final JsonNodeTrx writer : List.of(stubborn, healthy)) {
      verify(writer).rollback();
      verify(writer).close();
      verify(writer, never()).commit();
    }
    verify(closed, never()).getNodeTrx();
  }

  @Test
  void anXmlStoreDiscardsAtItsClose() {
    inStores((json, xml) -> run(json, xml, "insert node <n/> into xn:doc('x','r')/a"));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("x"));
        final XmlResourceSession session = database.beginResourceSession("r");
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertEquals(1, session.getMostRecentRevisionNumber());
      reader.moveToDocumentRoot();
      reader.moveToFirstChild();
      assertEquals(0, reader.getChildCount());
    }
  }

  private static JsonResourceSession holding(final JsonNodeTrx writer) {
    final JsonResourceSession session = mock(JsonResourceSession.class);
    when(session.getNodeTrx()).thenReturn(Optional.of(writer));
    return session;
  }

  /** The number of revisions and the first item of the array. */
  private record Saved(int revisions, int first) {
  }

  private Saved savedJson() {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("j"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      reader.moveToDocumentRoot();
      reader.moveToFirstChild();
      reader.moveToFirstChild();
      return new Saved(session.getMostRecentRevisionNumber(), reader.getNumberValue().intValue());
    }
  }

  @FunctionalInterface
  private interface Use {
    void of(BasicJsonDBStore json, BasicXmlDBStore xml);
  }

  private void inStores(final Use use) {
    try (final BasicJsonDBStore json = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicXmlDBStore xml = BasicXmlDBStore.newBuilder().location(directory).build()) {
      json.create("j", "r", "[1]");
      xml.create("x", "r", new DocumentParser("<a/>"));
      use.of(json, xml);
    }
    Databases.clearGlobalCaches();
  }

  /** Runs a query of an embedded caller who commits explicitly, so its writers stay open. */
  private static void run(final BasicJsonDBStore json, final BasicXmlDBStore xml, final String query) {
    final SirixQueryContext context =
        SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.EXPLICIT);
    new Query(SirixCompileChain.createWithNodeAndJsonStore(xml, json), query).evaluate(context);
  }
}
