package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.index.pageskip.PageSkipRegistry;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404: truncation destroys revisions and later commits reuse their numbers. A query that names
 * such a number, or reads the latest revision, answers from the revision that exists now, whatever
 * the process answered for the same number before.
 */
final class TruncatedHistoryQueryConformanceTest {
  private static final String DATABASE = "db";
  private static final String RESOURCE = "r";
  private static final String[] SOURCE_PATH = {"[]"};

  /** Revision 1 of every test. */
  private static final String FIRST = "[{\"age\":30,\"dept\":\"Eng\"},{\"age\":45,\"dept\":\"Sales\"}]";

  @TempDir
  Path directory;

  @BeforeEach
  @AfterEach
  void isolateProcessState() {
    ProjectionIndexRegistry.clear();
    PageSkipRegistry.clear();
    SequentialPipelineStrategy.setVectorizedExecutor(null);
  }

  /**
   * A chain bound to a store keeps one executor per document revision, with the answers it memoised.
   */
  @Test
  @Verifies("TXN-404")
  void aStoreBoundChainAnswersFromTheReissuedRevision() {
    try (BasicJsonDBStore store = store();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      run(chain, context, "jn:store('db','r','" + FIRST + "')");
      try (Database<JsonResourceSession> database = open();
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertAnswersFollowTheReissuedRevision(chain, store, session);
      }
    }
  }

  /**
   * So does a chain bound to one session. That chain also keeps a reader for the results of its
   * queries; closing it by the ID the refusal names leaves the chain usable.
   */
  @Test
  @Verifies("TXN-404")
  void aSessionBoundChainAnswersFromTheReissuedRevision() {
    try (BasicJsonDBStore store = store();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain setup = SirixCompileChain.createWithJsonStore(store)) {
      run(setup, context, "jn:store('db','r','" + FIRST + "')");
      try (Database<JsonResourceSession> database = open();
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store, session)) {
        assertAnswersFollowTheReissuedRevision(chain, store, session);
      }
    }
  }

  /**
   * The reader a chain keeps is out of the caller's sight, so closing the chain has to release it.
   */
  @Test
  @Verifies("TXN-404")
  void closingTheChainReleasesTheReaderItKept() {
    try (BasicJsonDBStore store = store();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain setup = SirixCompileChain.createWithJsonStore(store)) {
      run(setup, context, "jn:store('db','r','" + FIRST + "')");
      append(setup, context, "{\"age\":1000,\"dept\":\"Eng\"}");
      try (Database<JsonResourceSession> database = open();
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        try (SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store, session)) {
          assertEquals("1075", answer(chain, store, sum(2)));
          final SirixRevisionInUseException refusal =
              assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(1));
          assertTrue(refusal.getMessage().contains("query compile chains"), refusal.getMessage());
        }
        writer.truncateTo(1);
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    }
  }

  /**
   * Without a path summary a scan learns on which pages a field occurs. That knowledge belongs to the
   * revision it was learned from: a commit may add the field to another page without adding a page,
   * and a truncation lets such a commit reuse the number.
   */
  @Test
  @Verifies("TXN-404")
  @Verifies("QRY-403")
  void aScanVisitsThePagesOfTheRevisionItReads() {
    final StringBuilder records = new StringBuilder("[{\"rare\":5}");
    for (int i = 1; i < 999; i++) {
      records.append(",{\"amount\":").append(i + 1).append('}');
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve(DATABASE)));
    try (Database<JsonResourceSession> database = open()) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(false).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE); BasicJsonDBStore store = store()) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records.append(']').toString()));
        }
        final int first = session.getMostRecentRevisionNumber();
        assertEquals("1", freshAnswer(store, countRare(first)));
        renameAmountOfRecord(session, 900);
        assertEquals("2", freshAnswer(store, countRare(first + 1)), "after a commit");
        assertEquals("1", freshAnswer(store, countRare(first)), "of the older revision");
        assertEquals("2", freshAnswer(store, countRare(first + 1)));

        truncate(session, first);
        renameAmountOfRecord(session, 500);
        assertEquals("2", freshAnswer(store, countRare(first + 1)), "of the revision that reuses the number");
        assertEquals("506",
            freshAnswer(store, "sum(for $r in " + document(first + 1) + "[] where $r.rare gt 1 return $r.rare)"));
      }
    }
  }

  private static String countRare(final int revision) {
    return "count(for $r in " + document(revision) + "[] where $r.rare gt 1 return $r)";
  }

  /** Turn the field {@code amount} of one record into {@code rare}, which adds no page. */
  private static void renameAmountOfRecord(final JsonResourceSession session, final int index) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      for (int i = 0; i < index; i++) {
        assertTrue(writer.moveToRightSibling());
      }
      assertTrue(writer.moveToFirstChild());
      writer.setObjectKeyName("rare");
      writer.commit();
    }
  }

  /**
   * The decoded projection of a destroyed revision is not served for the revision that reuses its
   * number.
   */
  @Test
  @Verifies("TXN-404")
  void aProjectionAnswersFromTheReissuedRevision() {
    try (BasicJsonDBStore store = store();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      run(chain, context, "jn:store('db','r','" + FIRST + "')");
      run(chain, context, """
          let $doc := jn:doc('db','r')
          let $stats := jn:create-projection-index($doc, '/[]', ('/[]/age', '/[]/dept'), ('long', 'string'))
          return {"revision": sdb:commit($doc)}
          """);
      ProjectionIndexRegistry.clear();
      assertAProjectionAnswersFromTheReissuedRevision(chain, context, store);
    }
  }

  /**
   * A compiled query outlives the database handle it first ran on: closing its context closes the
   * store's databases, and the next evaluation answers all the same.
   */
  @Test
  void aCompiledQueryOverAProjectionCanBeRepeated() {
    try (BasicJsonDBStore store = store(); SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      answer(chain, store, "jn:store('db','r','" + FIRST + "')");
      answer(chain, store, """
          let $doc := jn:doc('db','r')
          let $stats := jn:create-projection-index($doc, '/[]', ('/[]/age', '/[]/dept'), ('long', 'string'))
          return {"revision": sdb:commit($doc)}
          """);
      final Query latest = new Query(chain, sum(-1));
      final long served = ProjectionIndexCatalog.servedCount();
      assertEquals("75", evaluate(latest, store));
      assertEquals("75", evaluate(latest, store));
      assertEquals("75", answer(chain, store, sum(-1)));
      assertTrue(ProjectionIndexCatalog.servedCount() > served, "the projection must have answered");
    }
  }

  private void assertAProjectionAnswersFromTheReissuedRevision(final SirixCompileChain chain,
      final SirixQueryContext context, final BasicJsonDBStore store) {
    try (Database<JsonResourceSession> database = open();
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final int indexed = session.getMostRecentRevisionNumber();
      append(chain, context, "{\"age\":1000,\"dept\":\"Eng\"}");
      final int reissued = session.getMostRecentRevisionNumber();
      assertEquals(indexed + 1, reissued);
      assertEquals(3, projectedRows(session, reissued));
      final long served = ProjectionIndexCatalog.servedCount();
      assertEquals("1075", freshAnswer(store, sum(reissued)));
      assertTrue(ProjectionIndexCatalog.servedCount() > served, "the projection must have answered");

      truncate(session, indexed);
      run(chain, context, "delete json jn:doc('db','r')[0]");

      assertEquals(reissued, session.getMostRecentRevisionNumber());
      assertEquals(1, projectedRows(session, reissued));
      assertEquals("45", freshAnswer(store, sum(reissued)));
      assertEquals("Sales 1", freshAnswer(store, "for $r in jn:doc('db','r'," + reissued
          + ")[] let $d := $r.dept group by $d return concat($d, ' ', count($r))"));
    }
  }

  private static void assertAnswersFollowTheReissuedRevision(final SirixCompileChain chain,
      final BasicJsonDBStore store, final JsonResourceSession session) {
    try (SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
      append(chain, context, "{\"age\":1000,\"dept\":\"Eng\"}");
      assertEquals(2, session.getMostRecentRevisionNumber());
      final Query latest = new Query(chain, sum(-1));
      assertEquals("1075", evaluate(latest, store));
      assertEquals("1075", answer(chain, store, sum(2)));
      assertEquals("2", answer(chain, store, countAbove(2)));
      assertEquals("2", answer(chain, store, countEng(2)));

      truncate(session, 1);
      append(chain, context, "{\"age\":7,\"dept\":\"HR\"}");

      assertEquals(2, session.getMostRecentRevisionNumber());
      assertEquals("82", evaluate(latest, store), "a query compiled before the truncation");
      assertEquals("82", answer(chain, store, sum(2)));
      assertEquals("1", answer(chain, store, countAbove(2)));
      assertEquals("1", answer(chain, store, countEng(2)));
      assertEquals("75", answer(chain, store, sum(1)), "a retained revision keeps its answer");
    }
  }

  private static String sum(final int revision) {
    return "sum(for $r in " + document(revision) + "[] return $r.age)";
  }

  private static String countAbove(final int revision) {
    return "count(for $r in " + document(revision) + "[] where $r.age gt 40 return $r)";
  }

  private static String countEng(final int revision) {
    return "count(for $r in " + document(revision) + "[] where $r.dept eq 'Eng' return $r)";
  }

  private static String document(final int revision) {
    return revision < 0
        ? "jn:doc('db','r')"
        : "jn:doc('db','r'," + revision + ")";
  }

  private static long projectedRows(final JsonResourceSession session, final int revision) {
    return ProjectionIndexCatalog.countRowsFromDescriptors(session,
        session.getResourceConfig().getResource().toString(), revision, SOURCE_PATH);
  }

  private static void append(final SirixCompileChain chain, final SirixQueryContext context, final String objects) {
    run(chain, context, "append json (" + objects + ") into jn:doc('db','r')");
  }

  private static void truncate(final JsonResourceSession session, final int revision) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      try {
        writer.truncateTo(revision);
      } catch (final SirixRevisionInUseException refusal) {
        for (final OpenReader reader : refusal.getReaders()) {
          session.getNodeReadTrxByTrxId(reader.id()).orElseThrow().close();
        }
        writer.truncateTo(revision);
      }
    }
  }

  /** A second handle, so that the test does not depend on the sessions queries open and close. */
  private Database<JsonResourceSession> open() {
    return Databases.openJsonDatabase(directory.resolve(DATABASE));
  }

  private BasicJsonDBStore store() {
    return BasicJsonDBStore.newBuilder().location(directory).build();
  }

  private static String freshAnswer(final BasicJsonDBStore store, final String query) {
    try (SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      return answer(chain, store, query);
    }
  }

  private static String answer(final SirixCompileChain chain, final BasicJsonDBStore store, final String query) {
    return evaluate(new Query(chain, query), store);
  }

  private static String evaluate(final Query query, final BasicJsonDBStore store) {
    final StringWriter result = new StringWriter();
    try (SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        PrintWriter writer = new PrintWriter(result)) {
      query.serialize(context, writer);
    }
    return result.toString();
  }

  private static void run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    new Query(chain, query).evaluate(context);
  }
}
