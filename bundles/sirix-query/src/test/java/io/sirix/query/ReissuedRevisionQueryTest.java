package io.sirix.query;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.function.ToIntFunction;

import io.brackit.query.Query;
import io.sirix.JsonTestHelper;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404: a truncation hands the number of a removed revision to the next commit. What the process
 * derived from the removed revision must not answer a query on the new one.
 */
@Verifies("TXN-404")
public final class ReissuedRevisionQueryTest {

  private static final String DATABASE = "json-path1";
  private static final String RESOURCE = "ages.jn";
  private static final String DOCUMENT = "jn:doc('" + DATABASE + "','" + RESOURCE + "')";
  private static final String SUM = "sum(for $r in " + DOCUMENT + "[] return $r.age)";

  @BeforeEach
  void setUp() throws IOException {
    JsonTestHelper.deleteEverything();
    evaluateOnItsOwn("jn:store('" + DATABASE + "','" + RESOURCE + "','[{\"age\":10},{\"age\":20},{\"age\":30}]')");
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  /** The compile chain keeps an executor, with the answers it computed, for each revision. */
  @Test
  void aChainAnswersARevisionIssuedAgainFromItsOwnContent() throws IOException {
    try (final BasicJsonDBStore store = newStore();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      final JsonResourceSession session = session(store);
      final int removed = insertAge(session, 100);
      assertEquals("160", evaluate(chain, context, SUM));

      truncateTo(session, removed - 1);
      assertEquals("60", evaluate(chain, context, SUM));

      assertEquals(removed, insertAge(session, 7));
      assertEquals("67", evaluate(chain, context, SUM));
    }
  }

  /** Every step opens the store anew, so that only state shared by the process can be stale. */
  @Test
  void aProjectionAnswersARevisionIssuedAgainFromItsOwnContent() throws IOException {
    evaluateOnItsOwn("let $doc := " + DOCUMENT
        + " let $stats := jn:create-projection-index($doc, '/[]', ('/[]/age'), ('long')) return sdb:commit($doc)");
    final int removed = onItsOwn(session -> insertAge(session, 100));
    final long served = ProjectionIndexCatalog.servedCount();
    assertEquals("160", evaluateOnItsOwn(SUM));
    assertTrue(ProjectionIndexCatalog.servedCount() > served, "the projection must answer the query");

    onItsOwn(session -> truncateTo(session, removed - 1));
    assertEquals("60", evaluateOnItsOwn(SUM));

    assertEquals(removed, onItsOwn(session -> insertAge(session, 7)));
    assertEquals("67", evaluateOnItsOwn(SUM));
  }

  private static JsonResourceSession session(final BasicJsonDBStore store) {
    return store.lookup(DATABASE).getDatabase().beginResourceSession(RESOURCE);
  }

  /** Commits one more record and returns the number of the revision. */
  private static int insertAge(final JsonResourceSession session, final int age) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"age\":" + age + "}"));
    }
    return session.getMostRecentRevisionNumber();
  }

  private static int truncateTo(final JsonResourceSession session, final int revision) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(revision);
    }
    return session.getMostRecentRevisionNumber();
  }

  private static int onItsOwn(final ToIntFunction<JsonResourceSession> step) {
    try (final BasicJsonDBStore store = newStore()) {
      return step.applyAsInt(session(store));
    }
  }

  private static String evaluateOnItsOwn(final String query) throws IOException {
    try (final BasicJsonDBStore store = newStore();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      return evaluate(chain, context, query);
    }
  }

  private static String evaluate(final SirixCompileChain chain, final SirixQueryContext context, final String query)
      throws IOException {
    try (final ByteArrayOutputStream out = new ByteArrayOutputStream();
        final PrintWriter writer = new PrintWriter(out)) {
      new Query(chain, query).serialize(context, writer);
      writer.flush();
      return out.toString(StandardCharsets.UTF_8);
    }
  }

  private static BasicJsonDBStore newStore() {
    return BasicJsonDBStore.newBuilder().location(JsonTestHelper.PATHS.PATH1.getFile().getParent()).build();
  }
}
