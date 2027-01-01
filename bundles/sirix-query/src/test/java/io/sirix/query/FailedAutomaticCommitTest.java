package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.QNm;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.fault.ForceFaults;
import io.sirix.query.PartialCommitException.CommittedResource;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBObject;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** QRY-814: an automatic commit that fails leaves no writer open and says what it has saved. */
@Verifies("QRY-814")
final class FailedAutomaticCommitTest {

  private static final List<String> JSON = List.of("a", "b", "c");

  private static final List<String> XML = List.of("x", "y");

  private static final String CHANGE_ALL = """
      (insert json 2 into jn:doc('a','r'), insert json 2 into jn:doc('b','r'), insert json 2 into jn:doc('c','r'),
       insert node <n/> into xn:doc('x','r')/r, insert node <n/> into xn:doc('y','r')/r)""";

  @TempDir
  private Path temporary;

  private Path directory;

  @BeforeEach
  void realDirectory() throws IOException {
    directory = temporary.toRealPath();
  }

  /** The stores and the context of an embedded caller, who keeps them open when a query fails. */
  private final class Caller implements AutoCloseable {
    private final Path location;
    private final BasicJsonDBStore json;
    private final BasicXmlDBStore xml;
    private final SirixCompileChain chain;
    private final SirixQueryContext context;

    Caller(final Path location) {
      this.location = location;
      json = BasicJsonDBStore.newBuilder().location(location).build();
      xml = BasicXmlDBStore.newBuilder().location(location).build();
      chain = SirixCompileChain.createWithNodeAndJsonStore(xml, json);
      context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.AUTO);
      for (final String name : JSON) {
        json.create(name, "r", "[1]");
      }
      for (final String name : XML) {
        xml.create(name, "r", new DocumentParser("<r/>"));
      }
    }

    void run(final String query) {
      new Query(chain, query).execute(context);
    }

    String read(final String query) {
      final StringWriter out = new StringWriter();
      new Query(chain, query).serialize(context, new PrintWriter(out, true));
      return out.toString();
    }

    JsonResourceSession json(final String name) {
      return json.lookup(name).getDatabase().beginResourceSession("r");
    }

    ResourceSession<?, ? extends NodeTrx> session(final String name) {
      return JSON.contains(name)
          ? json(name)
          : xml.lookup(name).getDatabase().beginResourceSession("r");
    }

    @Override
    public void close() {
      chain.close();
      context.close();
      json.close();
      xml.close();
    }
  }

  private static List<String> all() {
    final List<String> names = new ArrayList<>(JSON);
    names.addAll(XML);
    return names;
  }

  private static int savedRevision(final Path location, final String name) {
    try (Database<? extends ResourceSession<?, ?>> database = JSON.contains(name)
        ? Databases.openJsonDatabase(location.resolve(name))
        : Databases.openXmlDatabase(location.resolve(name));
        ResourceSession<?, ?> session = database.beginResourceSession("r")) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static List<String> names(final PartialCommitException partial) {
    final List<String> names = new ArrayList<>();
    for (final CommittedResource resource : partial.committed()) {
      assertEquals("r", resource.resourceName());
      assertEquals(2, resource.revision());
      names.add(resource.databaseName());
    }
    return names;
  }

  /**
   * The disk fails at every barrier of the commits in turn. Whichever it is: the resources before it are
   * saved and named, the ones after it hold nothing of the query, and no writer is left.
   */
  @Test
  void everyFailureOfTheStorageIsReportedWithWhatWasSaved() {
    final List<List<String>> reports = new ArrayList<>();
    for (int barrier = 1;; barrier++) {
      final Path location = directory.resolve("b" + barrier);
      try (ForceFaults faults = ForceFaults.install(location)) {
        final List<String> reported;
        final boolean fired;
        try (Caller caller = new Caller(location)) {
          faults.arm(barrier, ForceFaults.Loss.LOST);
          RuntimeException failure = null;
          try {
            caller.run(CHANGE_ALL);
          } catch (final RuntimeException expected) {
            failure = expected;
          }
          fired = faults.fired();
          final boolean afterTheCommit = faults.closeBarriers().contains(barrier);
          faults.arm(0, ForceFaults.Loss.KEPT);
          for (final String name : all()) {
            assertTrue(caller.session(name).getNodeTrx().isEmpty(), "barrier " + barrier + ": writer of " + name);
          }
          if (failure == null) {
            reported = all();
            assertTrue(!fired || afterTheCommit, "barrier " + barrier);
          } else if (failure instanceof PartialCommitException partial) {
            reported = names(partial);
            assertFalse(reported.isEmpty());
            for (final String name : all()) {
              assertTrue(partial.getMessage().contains("'" + name + "'"), partial.getMessage());
            }
            if (!afterTheCommit) {
              final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(partial);
              assertNotNull(unknown);
              assertEquals(all().get(reported.size()), unknown.getDatabaseName());
            }
          } else {
            reported = List.of();
          }
        }
        assertEquals(all().subList(0, reported.size()), reported, "barrier " + barrier);
        for (int i = 0; i < all().size(); i++) {
          // What became of the one whose barrier failed is unknown until its database is opened again.
          if (i != reported.size()) {
            assertEquals(i < reported.size()
                ? 2
                : 1, savedRevision(location, all().get(i)), "barrier " + barrier + ": " + all().get(i));
          }
        }
        reports.add(reported);
        if (!fired) {
          break;
        }
      }
    }
    for (int saved = 0; saved <= all().size(); saved++) {
      assertTrue(reports.contains(all().subList(0, saved)), saved + " saved: " + reports);
    }
  }

  /** The caller's own writer, which refuses to commit, belongs to the query that changed it as well. */
  @Test
  void aRefusedCommitGivesUpTheWritersOfTheCallerToo() {
    try (Caller caller = new Caller(directory)) {
      final IllegalStateException refusal = new IllegalStateException("refused by the caller");
      final JsonNodeTrx held = caller.json("b").beginNodeTrx();
      held.addPreCommitHook(_ -> {
        throw refusal;
      });
      final PartialCommitException partial =
          assertThrows(PartialCommitException.class, () -> caller.run(CHANGE_ALL));
      assertSame(refusal, partial.getCause());
      assertEquals(List.of(new CommittedResource("a", "r", 2)), partial.committed());
      assertTrue(held.isClosed());
      for (final String name : all()) {
        final ResourceSession<?, ? extends NodeTrx> session = caller.session(name);
        assertTrue(session.getNodeTrx().isEmpty(), name);
        assertEquals("a".equals(name)
            ? 2
            : 1, session.getMostRecentRevisionNumber(), name);
      }

      // The next query of the same context is not charged with the changes of the failed one.
      caller.run("insert json 3 into jn:doc('b','r')");
      assertEquals("[1,2] [1,3] [1]", caller.read("(jn:doc('a','r'), jn:doc('b','r'), jn:doc('c','r'))"));
      assertEquals(2, caller.json("a").getMostRecentRevisionNumber());
    }
  }

  /** Nothing was saved, so the failure is reported as it is. */
  @Test
  void theFirstCommitThatFailsIsReportedAsItIs() {
    try (Caller caller = new Caller(directory)) {
      final IllegalStateException refusal = new IllegalStateException("refused by the caller");
      caller.json("a").beginNodeTrx().addPreCommitHook(_ -> {
        throw refusal;
      });
      assertSame(refusal, assertThrows(IllegalStateException.class, () -> caller.run(CHANGE_ALL)));
      for (final String name : all()) {
        final ResourceSession<?, ? extends NodeTrx> session = caller.session(name);
        assertTrue(session.getNodeTrx().isEmpty(), name);
        assertEquals(1, session.getMostRecentRevisionNumber(), name);
      }
      caller.run(CHANGE_ALL);
      assertEquals("[1,2] [1,2] [1,2]", caller.read("(jn:doc('a','r'), jn:doc('b','r'), jn:doc('c','r'))"));
    }
  }

  /** An error of the machine stays what it is, and carries what was saved. */
  @Test
  void anErrorKeepsItsTypeAndCarriesWhatWasSaved() {
    try (Caller caller = new Caller(directory)) {
      final StackOverflowError error = new StackOverflowError("injected");
      caller.json("b").beginNodeTrx().addPreCommitHook(_ -> {
        throw error;
      });
      assertSame(error, assertThrows(StackOverflowError.class, () -> caller.run(CHANGE_ALL)));
      assertEquals(1, error.getSuppressed().length);
      assertEquals(List.of("a"), names((PartialCommitException) error.getSuppressed()[0]));
      for (final String name : all()) {
        assertTrue(caller.session(name).getNodeTrx().isEmpty(), name);
      }
    }
  }

  /** An item read before the query shows what is stored again, not what was rolled back. */
  @Test
  void aRetainedItemDoesNotShowWhatWasRolledBack() {
    try (Caller caller = new Caller(directory)) {
      caller.json.create("o", "r", "{\"k\":1}");
      final JsonDBObject retained = (JsonDBObject) caller.json.lookup("o").getDocument("r");
      assertEquals(1, ((Numeric) retained.get(new QNm("k"))).intValue());
      retained.getResourceSession().beginNodeTrx().addPreCommitHook(_ -> {
        throw new IllegalStateException("refused by the caller");
      });
      caller.context.bind(new QNm("o"), retained);
      assertThrows(PartialCommitException.class, () -> caller.run("""
          declare variable $o external;
          (insert json 2 into jn:doc('a','r'), replace json value of $o.k with 5)"""));
      assertEquals(1, ((Numeric) retained.get(new QNm("k"))).intValue());
    }
  }
}
