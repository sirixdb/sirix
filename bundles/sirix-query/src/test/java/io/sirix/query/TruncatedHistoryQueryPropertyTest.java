package io.sirix.query;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-404 over generated histories of commits, truncations and queries: one long-lived compile
 * chain answers about a revision number what the revision of that number holds now. The model is
 * the list of the values each revision holds.
 */
@Verifies("TXN-404")
final class TruncatedHistoryQueryPropertyTest {
  private static final int THRESHOLD = 500;

  enum Kind {
    APPEND, TRUNCATE, ASK
  }

  /** What the resource is stored with, which decides the route a query takes. */
  enum Shape {
    PLAIN, WITHOUT_PATH_SUMMARY, WITH_PROJECTION
  }

  /** One step; {@code number} is the value to append, or selects the revision a step refers to. */
  record Step(Kind kind, int number) {
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return Combinators.combine(
        Arbitraries.frequency(Tuple.of(4, Kind.APPEND), Tuple.of(2, Kind.TRUNCATE), Tuple.of(4, Kind.ASK)),
        Arbitraries.integers().between(1, 1000)).as(Step::new).list().ofMinSize(6).ofMaxSize(16);
  }

  @Property(tries = 40)
  void aLongLivedChainAnswersFromTheHistoryThatExists(@ForAll("steps") final List<Step> steps,
      @ForAll final Shape shape) throws Exception {
    final Path root = Files.createTempDirectory("sirix-truncated-queries-");
    final Path path = root.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("r").buildPathSummary(shape != Shape.WITHOUT_PATH_SUMMARY).build());
      try (JsonResourceSession session = database.beginResourceSession("r");
          BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(root).build();
          SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"v\":1}]"));
        }
        if (shape == Shape.WITH_PROJECTION) {
          answer(chain, store, """
              let $doc := jn:doc('db','r')
              let $stats := jn:create-projection-index($doc, '/[]', ('/[]/v'), ('long'))
              return sdb:commit($doc)
              """);
        }
        run(steps, session, chain, store);
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  private static void run(final List<Step> steps, final JsonResourceSession session, final SirixCompileChain chain,
      final BasicJsonDBStore store) {
    final int oldest = session.getMostRecentRevisionNumber();
    final List<List<Integer>> revisions = new ArrayList<>(List.of(List.of(1)));
    final Query latest = new Query(chain, "sum(for $r in jn:doc('db','r')[] return $r.v)");
    for (final Step step : steps) {
      final int chosen = step.number() % revisions.size();
      switch (step.kind()) {
        case APPEND -> {
          answer(chain, store, "append json {\"v\":" + step.number() + "} into jn:doc('db','r')");
          final List<Integer> values = new ArrayList<>(revisions.getLast());
          values.add(step.number());
          revisions.add(values);
        }
        case TRUNCATE -> {
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.truncateTo(oldest + chosen);
          }
          revisions.subList(chosen + 1, revisions.size()).clear();
        }
        case ASK -> check(chain, store, oldest + chosen, revisions.get(chosen));
      }
      assertEquals(oldest + revisions.size() - 1, session.getMostRecentRevisionNumber());
      assertEquals(sum(revisions.getLast()), evaluate(latest, store), "of the latest revision");
    }
    for (int i = 0; i < revisions.size(); i++) {
      check(chain, store, oldest + i, revisions.get(i));
    }
  }

  private static void check(final SirixCompileChain chain, final BasicJsonDBStore store, final int revision,
      final List<Integer> values) {
    final String records = "for $r in jn:doc('db','r'," + revision + ")[] ";
    assertEquals(sum(values), answer(chain, store, "sum(" + records + "return $r.v)"), "sum at " + revision);
    assertEquals(String.valueOf(values.stream().filter(value -> value > THRESHOLD).count()),
        answer(chain, store, "count(" + records + "where $r.v gt " + THRESHOLD + " return $r)"),
        "count at " + revision);
  }

  private static String sum(final List<Integer> values) {
    return String.valueOf(values.stream().mapToLong(Integer::longValue).sum());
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
}
