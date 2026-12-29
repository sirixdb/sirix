package io.sirix.diff;

import com.google.gson.JsonArray;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.JsonRandomEdits.Edit;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import net.jqwik.api.statistics.Statistics;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-306 on random edits: the flat diff of any two revisions, in both directions, applied to the
 * first yields the second, and holds no operation without effect. What is served from the file of a
 * commit is held to the same rule.
 */
@Verifies("JAPI-306")
class JsonDiffReplayPropertyTest {

  private static final String DATABASE = "database";

  private static final AtomicInteger RESOURCES = new AtomicInteger();

  private static Path directory;
  private static Database<JsonResourceSession> database;

  @BeforeContainer
  static void open() throws IOException {
    directory = Files.createTempDirectory("sirix-json-diff-property-");
    final Path path = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
  }

  @AfterContainer
  static void close() throws IOException {
    database.close();
    try (final var files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }

  @Provide
  Arbitrary<String> documents() {
    return JsonRandomEdits.documents();
  }

  @Provide
  Arbitrary<List<Edit>> edits() {
    return JsonRandomEdits.edits(8);
  }

  @FunctionalInterface
  private interface Check {
    void accept(JsonResourceSession session, String resource) throws IOException;
  }

  @Property(tries = 400)
  void theDiffAppliedToTheFirstRevisionYieldsTheSecond(@ForAll("documents") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll final boolean hashes, @ForAll final boolean deweyIds,
      @ForAll final boolean pathSummary) throws IOException {
    history(document, edits, hashes, deweyIds, pathSummary, (session, resource) -> {
      final int newest = session.getMostRecentRevisionNumber();
      for (int from = 1; from <= newest; from++) {
        for (int to = 1; to <= newest; to++) {
          if (from != to) {
            assertReplay(session, from, to);
          }
        }
      }
    });
  }

  @Property(tries = 400)
  void theFileOfACommitAppliedToItsFirstRevisionYieldsTheSecond(@ForAll("documents") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll final boolean hashes, @ForAll final boolean deweyIds,
      @ForAll final boolean pathSummary) throws IOException {
    history(document, edits, hashes, deweyIds, pathSummary, (session, resource) -> {
      for (int from = 1; from < session.getMostRecentRevisionNumber(); from++) {
        assertRecorded(session, resource, from);
      }
    });
  }

  /**
   * Clause 5: where the file and the comparison describe the whole change by the same nodes, they
   * select the same ones below every start node and to every depth.
   */
  @Property(tries = 200)
  void aSelectionFromTheFileIsThatOfTheComparison(@ForAll("documents") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll final boolean hashes) throws IOException {
    history(document, edits, hashes, true, true, (session, resource) -> {
      for (int from = 1; from < session.getMostRecentRevisionNumber(); from++) {
        final Path file = recorded(resource, from);
        if (Files.exists(file)) {
          assertSelections(session, from, Files.readString(file));
        }
      }
    });
  }

  private static void assertSelections(final JsonResourceSession session, final int from, final String content) {
    final var serializer = new JsonDiffSerializer(DATABASE, session, from, from + 1, List.of());
    final var diff = new BasicJsonDiff(DATABASE);
    final boolean sameNodes = nodes(serializer.netOperations(JsonDiffReplay.operations(content))).equals(
        nodes(JsonDiffReplay.operations(diff.generateDiff(session, from, from + 1, 0, 0, false))));
    Statistics.label("both sources name the same nodes").collect(sameNodes);
    if (!sameNodes) {
      return;
    }
    final var before = JsonDiffReplay.read(session, from);
    final var after = JsonDiffReplay.read(session, from + 1);
    final Set<Long> keys = new TreeSet<>(before.nodes.keySet());
    keys.addAll(after.nodes.keySet());
    for (final long start : keys) {
      for (int depth = 0; depth <= 3; depth++) {
        final JsonArray selected;
        try {
          selected = serializer.netOperations(JsonDiffReplay.operations(content), start, depth == 0
              ? Long.MAX_VALUE
              : depth, false);
        } catch (final IllegalStateException unanswered) {
          Statistics.label("selection").collect("left to the comparison");
          continue;
        }
        Statistics.label("selection").collect("answered from the file");
        assertEquals(nodes(JsonDiffReplay.operations(diff.generateDiff(session, from, from + 1, start, depth, false))),
            nodes(selected), "start node " + start + ", depth " + depth + ", revision " + from + "\nfirst:  " + before
                + "\nsecond: " + after);
      }
    }
  }

  /** The nodes the operations take away, bring in and update, whatever operations pair them. */
  private static Set<String> nodes(final JsonArray operations) {
    final Set<String> nodes = new TreeSet<>();
    for (final var element : operations) {
      final var operation = element.getAsJsonObject().entrySet().iterator().next();
      final var payload = operation.getValue().getAsJsonObject();
      switch (operation.getKey()) {
        case "replace" -> {
          nodes.add("delete " + payload.get("oldNodeKey"));
          nodes.add("insert " + payload.get("newNodeKey"));
        }
        case "update" ->
          nodes.add("update " + payload.get("nodeKey") + ' ' + payload.get("name") + ' ' + payload.get("value"));
        default -> nodes.add(operation.getKey() + ' ' + payload.get("nodeKey"));
      }
    }
    return nodes;
  }

  private static Path recorded(final String resource, final int from) {
    return directory.resolve(DATABASE)
                    .resolve("resources")
                    .resolve(resource)
                    .resolve("update-operations")
                    .resolve("diffFromRev" + from + "toRev" + (from + 1) + ".json");
  }

  private static void history(final String document, final List<Edit> edits, final boolean hashes,
      final boolean deweyIds, final boolean pathSummary, final Check check) throws IOException {
    final String resource = "r" + RESOURCES.incrementAndGet();
    database.createResource(ResourceConfiguration.newBuilder(resource)
                                                 .hashType(hashes
                                                     ? HashType.ROLLING
                                                     : HashType.NONE)
                                                 .descendantCounts(hashes)
                                                 .useDeweyIDs(deweyIds)
                                                 .buildPathSummary(pathSummary)
                                                 .storeDiffs(true)
                                                 .build());
    try (final var session = database.beginResourceSession(resource)) {
      try (final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        writer.commit();
        for (final Edit edit : edits) {
          final boolean fits = JsonRandomEdits.apply(writer, edit);
          Statistics.label("edit").collect(edit.op(), fits);
          if (fits && edit.commit()) {
            writer.commit();
          }
        }
        writer.commit();
      }
      check.accept(session, resource);
    }
  }

  private static void assertReplay(final JsonResourceSession session, final int from, final int to) {
    for (final boolean withData : new boolean[] {true, false}) {
      final String diff = new BasicJsonDiff(DATABASE).generateDiff(session, from, to, 0, 0, withData);
      check(session, from, to, JsonDiffReplay.operations(diff), withData, "computed");
    }
  }

  private static void assertRecorded(final JsonResourceSession session, final String resource, final int from)
      throws IOException {
    final Path file = recorded(resource, from);
    if (Files.exists(file)) {
      final String content = Files.readString(file);
      final var serializer = new JsonDiffSerializer(DATABASE, session, from, from + 1, List.of());
      check(session, from, from + 1, serializer.netOperations(JsonDiffReplay.operations(content)), false, "recorded");
      if (session.getResourceConfig().areDeweyIDsStored) {
        for (final boolean withData : new boolean[] {true, false}) {
          check(session, from, from + 1,
              serializer.netOperations(JsonDiffReplay.operations(content), 0, Long.MAX_VALUE, withData), withData,
              "selected");
        }
      }
    }
  }

  private static void check(final JsonResourceSession session, final int from, final int to, final JsonArray operations,
      final boolean withData, final String source) {
    final var before = JsonDiffReplay.read(session, from);
    final var after = JsonDiffReplay.read(session, to);
    try {
      JsonDiffReplay.assertYields(before, after, operations, withData);
    } catch (final AssertionError failure) {
      throw new AssertionError(source + " diff " + from + " -> " + to + ": " + failure.getMessage() + "\nfirst:  "
          + before + "\nsecond: " + after + "\ndiff:   " + operations, failure);
    }
  }
}
