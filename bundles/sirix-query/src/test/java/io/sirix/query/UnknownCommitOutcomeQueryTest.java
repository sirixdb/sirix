package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An updating query whose commit has an unknown outcome ({@code TXN-705}), against a storage whose
 * force fails: the query fails with the report of the unknown outcome under whatever the query
 * runtime wraps it in, a second query is refused with the same report instead of committing again,
 * the failed force is never issued again, and the reopened store shows the outcome the resolution
 * names.
 */
@Isolated
@Verifies("TXN-705")
final class UnknownCommitOutcomeQueryTest {

  @TempDir
  Path directory;

  private ForceFaults faults;

  @BeforeEach
  void installFaults() throws IOException {
    faults = ForceFaults.install(directory.toRealPath());
  }

  @AfterEach
  void removeFaults() {
    faults.close();
  }

  @ParameterizedTest
  @EnumSource(CommitStrategy.class)
  void anUpdatingQueryReportsTheUnknownOutcomeAndIsNotCommittedAgain(final CommitStrategy strategy) {
    final CommitOutcomeUnknownException unknown;
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicXmlDBStore xmlStore = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(xmlStore, store);
        final SirixQueryContext context =
            SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xmlStore, store, strategy)) {
      final JsonDBCollection collection = store.create("json", "data", "{\"a\":1}");
      context.setContextItem(collection.getDocument("data"));
      faults.arm(1, Loss.LOST);

      unknown = CommitOutcomeUnknownException.findIn(
          assertThrows(RuntimeException.class, () -> update(chain, context, strategy, "insert json {'b':2} into $$")));

      assertTrue(faults.fired(), "the armed barrier was never reached");
      assertNotNull(unknown, "the query failed without the report of the unknown outcome");
      assertEquals(2, unknown.getRevision());

      // The same query again is refused with the same report: nothing is committed a second time.
      context.setUpdateList(null);
      final CommitOutcomeUnknownException refused = CommitOutcomeUnknownException.findIn(
          assertThrows(RuntimeException.class, () -> update(chain, context, strategy, "insert json {'b':2} into $$")));
      assertNotNull(refused, "the second query was not refused with the report");
      assertEquals(unknown.getRevision(), refused.getRevision());
      assertEquals(unknown.getCommitTimestamp(), refused.getCommitTimestamp());
      assertSame(unknown.getCause(), refused.getCause());
      context.setUpdateList(null);

      // The store commits what is left open when it closes; a writer of the fenced resource makes
      // that close report the outcome too, instead of logging a failure and moving on.
      try {
        store.close();
      } catch (final CommitOutcomeUnknownException atClose) {
        assertSame(unknown.getCause(), atClose.getCause());
      }
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
    }

    faults.arm(0, Loss.KEPT);
    final int resolved;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("json"));
        final JsonResourceSession session = database.beginResourceSession("data")) {
      final CommitOutcome outcome = session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp());
      assertNotEquals(CommitOutcome.UNKNOWN, outcome, "a reopened resource knows the outcome");
      resolved = session.getMostRecentRevisionNumber();
      assertEquals(outcome == CommitOutcome.COMMITTED
          ? 2
          : 1, resolved);
    }

    // The reopened store accepts updates again, on top of the resolved history.
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final BasicXmlDBStore xmlStore = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(xmlStore, store);
        final SirixQueryContext context =
            SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xmlStore, store, CommitStrategy.AUTO)) {
      new Query(chain, "insert json {'c':3} into jn:doc('json','data')").execute(context);
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("json"));
        final JsonResourceSession session = database.beginResourceSession("data")) {
      assertEquals(resolved + 1, session.getMostRecentRevisionNumber());
    }
  }

  /** The same for an updating query over an XML document. */
  @ParameterizedTest
  @EnumSource(CommitStrategy.class)
  void anUpdatingXmlQueryReportsTheUnknownOutcomeAndIsNotCommittedAgain(final CommitStrategy strategy) {
    final CommitOutcomeUnknownException unknown;
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStoreAndCommitStrategy(store, strategy)) {
      final XmlDBCollection collection = store.create("xml", new DocumentParser("<r><a/></r>"));
      context.setContextItem(collection.getDocument());
      faults.arm(1, Loss.LOST);

      unknown = CommitOutcomeUnknownException.findIn(
          assertThrows(RuntimeException.class, () -> update(chain, context, strategy, "insert node <b/> into r")));

      assertTrue(faults.fired(), "the armed barrier was never reached");
      assertNotNull(unknown, "the query failed without the report of the unknown outcome");
      assertEquals(2, unknown.getRevision());

      context.setUpdateList(null);
      final CommitOutcomeUnknownException refused = CommitOutcomeUnknownException.findIn(
          assertThrows(RuntimeException.class, () -> update(chain, context, strategy, "insert node <b/> into r")));
      assertNotNull(refused, "the second query was not refused");
      assertEquals(unknown.getRevision(), refused.getRevision());
      assertSame(unknown.getCause(), refused.getCause());
      context.setUpdateList(null);
    }
    assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());

    faults.arm(0, Loss.KEPT);
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory.resolve("xml"));
        final XmlResourceSession session = database.beginResourceSession(unknown.getResourceName())) {
      final CommitOutcome outcome = session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp());
      assertNotEquals(CommitOutcome.UNKNOWN, outcome, "a reopened resource knows the outcome");
      assertEquals(outcome == CommitOutcome.COMMITTED
          ? 2
          : 1, session.getMostRecentRevisionNumber());
    }
  }

  /**
   * Clause 7: the store commits at its close what the queries left open. If that commit is the one
   * whose outcome is unknown, the close releases everything and then throws the report; it neither
   * logs it away nor rolls back. The reopened resource then knows the outcome.
   */
  @Test
  void theCloseThatCommitsWhatQueriesLeftOpenThrowsTheReport() {
    final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
    final BasicXmlDBStore xmlStore = BasicXmlDBStore.newBuilder().location(directory).build();
    final CommitOutcomeUnknownException unknown;
    try (final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(xmlStore, store);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xmlStore,
            store, CommitStrategy.EXPLICIT)) {
      final JsonDBCollection collection = store.create("json", "data", "{\"a\":1}");
      context.setContextItem(collection.getDocument("data"));
      // An explicit-commit update that nobody commits stays open in the store's writer.
      new Query(chain, "insert json {'b':2} into $$").execute(context);
      faults.arm(1, Loss.LOST);

      unknown = assertThrows(CommitOutcomeUnknownException.class, store::close);

      assertTrue(faults.fired(), "the armed barrier was never reached");
      assertEquals(2, unknown.getRevision());
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
    } finally {
      xmlStore.close();
    }

    // The close released the database although it threw: it can be opened and knows the outcome.
    faults.arm(0, Loss.KEPT);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("json"));
        final JsonResourceSession session = database.beginResourceSession("data")) {
      final CommitOutcome outcome = session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp());
      assertNotEquals(CommitOutcome.UNKNOWN, outcome, "a reopened resource knows the outcome");
      assertEquals(outcome == CommitOutcome.COMMITTED
          ? 2
          : 1, session.getMostRecentRevisionNumber());
    }
  }

  /**
   * Clause 7: a store failure reaches the query runtime by its cause, but the report of an unknown
   * outcome is itself what the caller must find, so it stays the cause of the query error.
   */
  @Test
  void aStoreFailureKeepsTheReportAsTheCauseOfTheDocumentError() {
    final IOException device = new IOException("EIO");
    final CommitOutcomeUnknownException unknown =
        new CommitOutcomeUnknownException("shop", "orders", 3, Instant.EPOCH, false, device);

    assertSame(unknown, DocumentFailures.of(unknown).getCause());
    assertSame(unknown, CommitOutcomeUnknownException.findIn(DocumentFailures.of(unknown)));
    // An ordinary store failure is reported by its cause, as before.
    assertSame(device, DocumentFailures.of(new SirixIOException(device)).getCause());
    assertNull(CommitOutcomeUnknownException.findIn(DocumentFailures.of(new SirixIOException(device))));
  }

  /**
   * Clause 5: an import builds the new document in a temporary database, which it removes. A failed
   * barrier in there is an ordinary failure, after which the next import works. Only the target's own
   * commit can leave an outcome to resolve, and the report then names the target.
   */
  @ParameterizedTest
  @ValueSource(strings = {"jn", "xn"})
  void anImportReportsAnUnknownOutcomeOnlyForItsTarget(final String language) {
    final boolean json = language.equals("jn");
    final String[] documents = json
        ? new String[] {"{\"a\":1}", "{\"a\":2}", "{\"a\":3}"}
        : new String[] {"<r><a/></r>", "<r><b/></r>", "<r><c/></r>"};
    int ordinary = 0;
    int unknownOutcomes = 0;
    int standing = 0;
    boolean reached = true;
    for (int barrier = 1; reached; barrier++) {
      final String name = language + barrier;
      faults.arm(0, Loss.KEPT);
      try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
          final BasicXmlDBStore xmlStore = BasicXmlDBStore.newBuilder().location(directory).build();
          final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(xmlStore, store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xmlStore,
              store, CommitStrategy.AUTO)) {
        if (json) {
          store.create(name, "doc", documents[0]);
        } else {
          xmlStore.create(name, "doc", new DocumentParser(documents[0]));
        }
        faults.arm(barrier, Loss.KEPT);
        RuntimeException failure = null;
        try {
          new Query(chain, "%s:import('%s','doc','%s')".formatted(language, name, documents[1])).evaluate(context);
        } catch (final RuntimeException reported) {
          failure = reported;
        }
        reached = faults.fired();
        assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
        if (failure == null) {
          continue;
        }
        final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(failure);
        final Query next = new Query(chain, "%s:import('%s','doc','%s')".formatted(language, name, documents[2]));
        final int head = json
            ? store.lookup(name).getDatabase().beginResourceSession("doc").getMostRecentRevisionNumber()
            : xmlStore.lookup(name).getDatabase().beginResourceSession("doc").getMostRecentRevisionNumber();
        if (unknown == null && head == 2) {
          // The close after the commit point failed: the revision stands, the next writer is refused.
          standing++;
          assertThrows(RuntimeException.class, () -> next.evaluate(context));
          assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
        } else if (unknown == null) {
          ordinary++;
          faults.arm(0, Loss.KEPT);
          next.evaluate(context);
        } else {
          assertEquals(1, head);
          unknownOutcomes++;
          assertEquals(name, unknown.getDatabaseName(), () -> "barriers: " + faults.trace());
          assertEquals("doc", unknown.getResourceName());
          assertEquals(2, unknown.getRevision());
        }
      }
    }
    assertTrue(ordinary > 0 && unknownOutcomes > 0, ordinary + " and " + unknownOutcomes);
    assertTrue(standing <= 1, "only the close of the writer follows the commit point: " + standing);
  }

  private static void update(final SirixCompileChain chain, final SirixQueryContext context,
      final CommitStrategy strategy, final String update) {
    new Query(chain, update).execute(context);
    if (strategy == CommitStrategy.EXPLICIT) {
      new Query(chain, "sdb:commit($$)").execute(context);
    }
  }
}
