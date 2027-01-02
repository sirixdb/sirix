package io.sirix.query;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.pageskip.PageSkipRegistry;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-403: what a scan learnt about the pages of one revision must not answer for another one. The
 * model is the list of the values that field {@code b} has in each revision. Every query runs in a
 * store of its own, so that only state shared by the process can be stale.
 */
@Verifies("QRY-403")
final class PageSkipRevisionPropertyTest {

  private static final String DATABASE = "page-skip";
  private static final String RESOURCE = "records.jn";
  /** Two nodes each: the records fill the first page and leave room on the second one. */
  private static final int RECORDS_WITHOUT_THE_FIELD = 600;

  private enum Change {
    APPEND, PREPEND, REMOVE_LAST, TRUNCATE
  }

  record Step(Change change, int value) {
  }

  @Example
  void aRecordAppendedToAPageWithoutTheFieldIsCounted() throws IOException {
    assertHistory(true, List.of(new Step(Change.APPEND, 70)));
  }

  /** Revision 1 is scanned first and has its own pages; revision 2 has the field on one more. */
  @Example
  void aScanOfALaterRevisionLeavesThePagesOfThatRevision() throws IOException {
    final Path directory = Files.createTempDirectory("page-skip");
    try {
      final Path database = directory.resolve(DATABASE);
      create(database, false);
      final List<List<Integer>> revisions = new ArrayList<>(List.of(List.of(5)));
      assertRevisions(directory, revisions);
      assertArrayEquals(new int[] {0}, pagesWithTheField(database, "b"));

      apply(database, new Step(Change.APPEND, 7), revisions);
      assertRevision(directory, revisions, 2);
      assertArrayEquals(new int[] {0, 1}, pagesWithTheField(database, "b"));
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  /** A page list is reused only if the next scan of the same revision does not lose it. */
  @Example
  void aRevisionKeepsThePagesOfEveryFieldScanned() throws IOException {
    final Path directory = Files.createTempDirectory("page-skip");
    try {
      final Path database = directory.resolve(DATABASE);
      create(database, false);
      assertRevisions(directory, List.of(List.of(5)));
      assertEquals(String.valueOf(RECORDS_WITHOUT_THE_FIELD), evaluate(directory,
          "count(for $r in jn:doc('" + DATABASE + "','" + RESOURCE + "',1)[] where $r.a ge 0 return $r)"));

      assertArrayEquals(new int[] {0}, pagesWithTheField(database, "b"));
      assertArrayEquals(new int[] {0, 1}, pagesWithTheField(database, "a"));
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  /**
   * TXN-404: the revision committed after a truncation has a lower number than one scanned before.
   */
  @Example
  void aRevisionIssuedAgainTakesOverFromAHigherOne() throws IOException {
    final Path directory = Files.createTempDirectory("page-skip");
    try {
      final Path database = directory.resolve(DATABASE);
      create(database, false);
      final List<List<Integer>> revisions = new ArrayList<>(List.of(List.of(5)));
      apply(database, new Step(Change.APPEND, 7), revisions);
      apply(database, new Step(Change.APPEND, 8), revisions);
      assertRevisions(directory, revisions);
      assertRevision(directory, revisions, 3);
      assertArrayEquals(new int[] {0, 1}, pagesWithTheField(database, "b"));

      apply(database, new Step(Change.TRUNCATE, 0), revisions);
      apply(database, new Step(Change.REMOVE_LAST, 0), revisions);
      assertRevisions(directory, revisions);
      assertArrayEquals(new int[] {0}, pagesWithTheField(database, "b"));
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  @Property(tries = 25)
  void everyRevisionIsCountedFromItsOwnPages(@ForAll final boolean pathSummary,
      @ForAll("histories") final List<Step> steps) throws IOException {
    assertHistory(pathSummary, steps);
  }

  @Provide
  Arbitrary<List<Step>> histories() {
    return Combinators.combine(Arbitraries.of(Change.class), Arbitraries.integers().between(0, 9))
                      .as(Step::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(6);
  }

  private static void assertHistory(final boolean pathSummary, final List<Step> steps) throws IOException {
    final Path directory = Files.createTempDirectory("page-skip");
    try {
      final Path database = directory.resolve(DATABASE);
      create(database, pathSummary);
      // The values of revision r are at index r - 1, in document order.
      final List<List<Integer>> revisions = new ArrayList<>();
      revisions.add(List.of(5));
      assertRevisions(directory, revisions);
      for (final Step step : steps) {
        apply(database, step, revisions);
        assertRevisions(directory, revisions);
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  /** The pages later scans of the newest revision read. */
  private static int[] pagesWithTheField(final Path path, final String field) {
    try (final var database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return PageSkipRegistry.lookup(session.getResourceConfig().getResource().toString())
                             .pagesOf(field.hashCode(), session.getMostRecentRevisionNumber(),
                                 session.getResourceConfig().getIncarnationId());
    }
  }

  private static void create(final Path path, final boolean pathSummary) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final StringBuilder records = new StringBuilder("[{\"b\":5}");
    for (int record = 0; record < RECORDS_WITHOUT_THE_FIELD; record++) {
      records.append(",{\"a\":").append(record).append('}');
    }
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(pathSummary).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records.append(']').toString()));
      }
    }
  }

  private static void apply(final Path path, final Step step, final List<List<Integer>> revisions) {
    final List<Integer> values = new ArrayList<>(revisions.getLast());
    try (final var database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      switch (step.change()) {
        case APPEND -> {
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"b\":" + step.value() + "}"));
          values.addLast(step.value());
          revisions.add(values);
        }
        case PREPEND -> {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"b\":" + step.value() + "}"));
          values.addFirst(step.value());
          revisions.add(values);
        }
        case REMOVE_LAST -> {
          assertTrue(writer.moveToLastChild());
          final boolean hasTheField = writer.moveToFirstChild() && "b".equals(writer.getName().getLocalName());
          writer.moveToParent();
          writer.remove();
          writer.commit();
          if (hasTheField) {
            values.removeLast();
          }
          revisions.add(values);
        }
        case TRUNCATE -> {
          final int kept = 1 + step.value() % revisions.size();
          writer.truncateTo(kept);
          revisions.subList(kept, revisions.size()).clear();
        }
      }
    }
  }

  /** The newest revision first, then the older ones, so that each follows a scan of another one. */
  private static void assertRevisions(final Path directory, final List<List<Integer>> revisions) throws IOException {
    for (int revision = revisions.size(); revision > 0; revision--) {
      assertRevision(directory, revisions, revision);
    }
  }

  private static void assertRevision(final Path directory, final List<List<Integer>> revisions, final int revision)
      throws IOException {
    final long expected = revisions.get(revision - 1).stream().filter(value -> value > 1).count();
    assertEquals(String.valueOf(expected), evaluate(directory,
        "count(for $r in jn:doc('" + DATABASE + "','" + RESOURCE + "'," + revision + ")[] where $r.b gt 1 return $r)"),
        "revision " + revision + " of " + revisions);
  }

  private static String evaluate(final Path directory, final String query) throws IOException {
    final var output = new ByteArrayOutputStream();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
        final var writer = new PrintWriter(output, false, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, writer);
    }
    return output.toString(StandardCharsets.UTF_8);
  }
}
