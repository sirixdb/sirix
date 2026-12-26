package io.sirix.service.json.serialize;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.JsonDiffReplay;
import io.sirix.diff.JsonDiffReplay.Node;
import io.sirix.diff.JsonDiffReplay.Tree;
import io.sirix.diff.JsonRandomEdits;
import io.sirix.diff.JsonRandomEdits.Edit;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * REST-302 against a plain model on random edits: the records of the diff-annotated read are those
 * clauses 1 to 6 name for the two revisions, and every source returns the same bytes (REST-308).
 * The model reads both revisions node by node and shares no code with the sources.
 */
@Verifies("REST-302")
@Verifies("REST-308")
class DiffReadModelPropertyTest {
  private static final String DATABASE = "db";
  private static final int RUNS_OFF = 1_000;

  private static final AtomicInteger RESOURCES = new AtomicInteger();

  private static Path directory;
  private static Database<JsonResourceSession> database;

  @BeforeContainer
  static void open() throws IOException {
    directory = Files.createTempDirectory("sirix-diff-read-property-");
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

  @Property(tries = 300)
  void everySourceNamesTheChangesOfTheModel(@ForAll("documents") final String document,
      @ForAll("edits") final List<Edit> edits, @ForAll final boolean hashes, @ForAll final boolean deweyIds)
      throws IOException {
    final String resource = "r" + RESOURCES.incrementAndGet();
    database.createResource(ResourceConfiguration.newBuilder(resource)
                                                 .hashType(hashes
                                                     ? HashType.ROLLING
                                                     : HashType.NONE)
                                                 .descendantCounts(hashes)
                                                 .useDeweyIDs(deweyIds)
                                                 .storeDiffs(true)
                                                 .build());
    try (final var session = database.beginResourceSession(resource)) {
      try (final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        writer.commit();
        for (final Edit edit : edits) {
          if (JsonRandomEdits.apply(writer, edit) && edit.commit()) {
            writer.commit();
          }
        }
        writer.commit();
      }
      final int newest = session.getMostRecentRevisionNumber();
      for (int from = 1; from < newest; from++) {
        for (int to = from + 1; to <= newest; to++) {
          assertSources(session, resource, from, to);
        }
      }
    }
  }

  private static void assertSources(final JsonResourceSession session, final String resource, final int from,
      final int to) throws IOException {
    final Tree before = JsonDiffReplay.read(session, from);
    final Tree after = JsonDiffReplay.read(session, to);
    final var model = new Model(before, after);
    final var plain = new CoreDiffRead.Request().runMin(RUNS_OFF);
    final String computed = read(session, resource, from, to, plain.copy());
    final String context = from + " -> " + to + "\nfirst:  " + before + "\nsecond: " + after + "\nread:   " + computed;
    final JsonObject response = JsonParser.parseString(computed).getAsJsonObject();
    model.assertTotals(response.getAsJsonObject("diff"), context);

    final Node root = after.document().children().isEmpty()
        ? null
        : after.document().children().getFirst();
    if (root != null && "unchanged".equals(model.change(root))) {
      model.assertRecords(response, root, context);
      assertEquals(computed, read(session, resource, from, to, plain.copy().scope(root.key(), false)),
          "the full comparison differs: " + context);
    }
    final List<JsonArray> steps = steps(resource, from, to);
    if (steps != null) {
      assertEquals(computed, read(session, resource, from, to, plain.copy().steps(steps)),
          "the recorded changes differ: " + context);
    }
  }

  private static String read(final JsonResourceSession session, final String resource, final int from, final int to,
      final CoreDiffRead.Request request) {
    try (final var before = session.beginNodeReadOnlyTrx(from); final var after = session.beginNodeReadOnlyTrx(to)) {
      return CoreDiffRead.serialize(before, after, DATABASE, resource, request).body();
    }
  }

  /**
   * @return the recorded operations of every commit of the span, or null when one commit has no file
   */
  private static List<JsonArray> steps(final String resource, final int from, final int to) throws IOException {
    final List<JsonArray> steps = new ArrayList<>();
    for (int revision = from; revision < to; revision++) {
      final Path file = directory.resolve(DATABASE)
                                 .resolve("resources")
                                 .resolve(resource)
                                 .resolve("update-operations")
                                 .resolve("diffFromRev" + revision + "toRev" + (revision + 1) + ".json");
      if (!Files.exists(file)) {
        return null;
      }
      steps.add(JsonDiffReplay.operations(Files.readString(file)));
    }
    return steps;
  }

  /** The change entries of REST-302, clause by clause, over two plain trees. */
  private static final class Model {
    private static final List<String> TYPES = List.of("inserted", "updated", "deleted", "replaced");

    private record Entry(Node node, String change) {
    }

    private final Tree before;
    private final Tree after;
    private final Map<Long, List<Entry>> records = new HashMap<>();
    private final Map<Long, String> changes = new HashMap<>();
    private final Map<Long, int[]> below = new HashMap<>();

    private Model(final Tree before, final Tree after) {
      this.before = before;
      this.after = after;
      compare(before.document(), after.document());
    }

    private String change(final Node retained) {
      return changes.get(retained.key());
    }

    /** Clauses 1 to 6 for one retained parent. @return the entries strictly below it, by type */
    private int[] compare(final Node oldParent, final Node newParent) {
      final int[] counts = new int[TYPES.size()];
      final List<Entry> entries = new ArrayList<>();
      final Set<Long> inPlace = inPlace(oldParent, newParent);
      int oldIndex = 0;
      int newIndex = 0;
      while (oldIndex <= oldParent.children().size() || newIndex <= newParent.children().size()) {
        final List<Node> deleted = new ArrayList<>();
        final List<Node> inserted = new ArrayList<>();
        oldIndex = gap(oldParent.children(), oldIndex, inPlace, deleted);
        newIndex = gap(newParent.children(), newIndex, inPlace, inserted);
        final int pairs = Math.min(deleted.size(), inserted.size());
        for (int pair = 0; pair < pairs; pair++) {
          entries.add(new Entry(deleted.get(pair), "replaced-old"));
          entries.add(new Entry(inserted.get(pair), "replaced-new"));
        }
        for (final Node node : deleted.subList(pairs, deleted.size())) {
          entries.add(new Entry(node, "deleted"));
        }
        for (final Node node : inserted.subList(pairs, inserted.size())) {
          entries.add(new Entry(node, "inserted"));
        }
        counts[TYPES.indexOf("replaced")] += pairs;
        counts[TYPES.indexOf("deleted")] += deleted.size() - pairs;
        counts[TYPES.indexOf("inserted")] += inserted.size() - pairs;
        if (oldIndex < oldParent.children().size()) {
          final Node oldChild = oldParent.children().get(oldIndex);
          final Node newChild = newParent.children().get(newIndex);
          assertEquals(oldChild.type(), newChild.type(), "one key never changes its kind");
          final boolean same =
              Objects.equals(oldChild.name(), newChild.name()) && Objects.equals(oldChild.value(), newChild.value());
          final String change = same
              ? "unchanged"
              : "updated";
          entries.add(new Entry(newChild, change));
          changes.put(newChild.key(), change);
          final int[] inner = compare(oldChild, newChild);
          for (int type = 0; type < counts.length; type++) {
            counts[type] += inner[type];
          }
          if (!same) {
            counts[TYPES.indexOf("updated")]++;
          }
        }
        oldIndex++;
        newIndex++;
      }
      records.put(newParent.key(), entries);
      below.put(newParent.key(), counts);
      return counts;
    }

    private static int gap(final List<Node> children, final int from, final Set<Long> inPlace,
        final List<Node> others) {
      int index = from;
      while (index < children.size() && !inPlace.contains(children.get(index).key())) {
        others.add(children.get(index++));
      }
      return index;
    }

    /** Clause 1: the longest common order with the lexicographically smallest new positions. */
    private static Set<Long> inPlace(final Node oldParent, final Node newParent) {
      final Map<Long, Integer> oldPositions = new HashMap<>();
      for (final Node child : oldParent.children()) {
        oldPositions.put(child.key(), oldPositions.size());
      }
      final List<Long> common = new ArrayList<>();
      for (final Node child : newParent.children()) {
        if (oldPositions.containsKey(child.key())) {
          common.add(child.key());
        }
      }
      final int[] longest = new int[common.size()];
      int remaining = 0;
      for (int first = common.size() - 1; first >= 0; first--) {
        longest[first] = 1;
        for (int next = first + 1; next < common.size(); next++) {
          if (oldPositions.get(common.get(first)) < oldPositions.get(common.get(next))) {
            longest[first] = Math.max(longest[first], 1 + longest[next]);
          }
        }
        remaining = Math.max(remaining, longest[first]);
      }
      final Set<Long> inPlace = new HashSet<>();
      int last = -1;
      for (int index = 0; index < common.size(); index++) {
        final int position = oldPositions.get(common.get(index));
        if (position > last && longest[index] == remaining) {
          inPlace.add(common.get(index));
          last = position;
          remaining--;
        }
      }
      return inPlace;
    }

    private void assertTotals(final JsonObject diff, final String context) {
      final int[] counts = below.get(0L);
      int total = 0;
      for (int type = 0; type < counts.length; type++) {
        assertEquals(counts[type], diff.getAsJsonObject("totalChangeCounts").get(TYPES.get(type)).getAsInt(),
            TYPES.get(type) + " entries, " + context);
        total += counts[type];
      }
      assertEquals(total, diff.get("totalChanges").getAsInt(), context);
    }

    /** Every retained record with a change below it lists the children the clauses name, in order. */
    private void assertRecords(final JsonObject record, final Node node, final String context) {
      final int[] counts = below.get(node.key());
      int total = 0;
      for (final int count : counts) {
        total += count;
      }
      final JsonObject metadata = record.getAsJsonObject("metadata");
      assertEquals(total, metadata.get("changes").getAsInt(), "changes below " + node.key() + ", " + context);
      if (total == 0) {
        return;
      }
      final List<String> expected = new ArrayList<>();
      for (final Entry entry : records.get(node.key())) {
        expected.add(entry.node.key() + " " + entry.change);
      }
      final List<String> actual = new ArrayList<>();
      final JsonArray children = record.getAsJsonArray("value");
      for (final var child : children) {
        final JsonObject childMetadata = child.getAsJsonObject().getAsJsonObject("metadata");
        actual.add(childMetadata.get("nodeKey").getAsLong() + " " + childMetadata.get("change").getAsString());
      }
      assertEquals(expected, actual, "children of " + node.key() + ", " + context);
      for (int index = 0; index < children.size(); index++) {
        final Entry entry = records.get(node.key()).get(index);
        if ("unchanged".equals(entry.change) || "updated".equals(entry.change)) {
          assertRecords(children.get(index).getAsJsonObject(), entry.node, context);
        }
      }
    }
  }
}
