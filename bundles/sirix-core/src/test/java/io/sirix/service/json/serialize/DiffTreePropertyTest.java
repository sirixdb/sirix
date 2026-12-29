package io.sirix.service.json.serialize;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.Size;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-312 over REST-302 to REST-304: for generated histories of nested arrays, the diff tree of
 * every revision pair is the one a plain model predicts from the two trees alone, and its root is
 * the body of the diff-annotated read, byte for byte.
 */
final class DiffTreePropertyTest {
  private static final int INSERTED = 0;
  private static final int UPDATED = 1;
  private static final int DELETED = 2;
  private static final int REPLACED = 3;

  enum Action {
    INSERT_NUMBER, INSERT_ARRAY, UPDATE, DELETE, COMMIT
  }

  /** One edit; {@code target} and {@code position} select among what the current tree offers. */
  record Edit(Action action, int target, int position, int value) {
  }

  /** A node of the model: a number when {@code value} is set, an array otherwise. */
  private record Node(long key, Integer value, List<Node> children) {
    int size() {
      int size = 1;
      for (final Node child : children) {
        size += child.size();
      }
      return size;
    }

    Node withValue(final int next) {
      return new Node(key, next, children);
    }

    /** An independent copy: the state one commit froze. */
    Node frozen() {
      final List<Node> copy = new ArrayList<>(children.size());
      for (final Node child : children) {
        copy.add(child.frozen());
      }
      return new Node(key, value, copy);
    }
  }

  /** What the model says about the records below one retained node. */
  private static final class Below {
    private final int[] counts = new int[4];
    private int mods;
    private int descs;

    int changes() {
      return counts[INSERTED] + counts[UPDATED] + counts[DELETED] + counts[REPLACED];
    }

    void add(final Below below) {
      for (int type = 0; type < counts.length; type++) {
        counts[type] += below.counts[type];
      }
      mods += below.mods;
      descs += below.descs;
    }
  }

  @Property(tries = 150)
  void theDiffTreeIsAFunctionOfTheTwoTrees(@ForAll("edits") @Size(max = 40) final List<Edit> edits,
      @ForAll final boolean hashed) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-diff-tree-");
    final Path path = directory.resolve("db");
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (var database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("r")
                                                     .storageType(StorageType.FILE_CHANNEL)
                                                     .hashType(hashed
                                                         ? HashType.ROLLING
                                                         : HashType.NONE)
                                                     .build());
        try (var session = database.beginResourceSession("r")) {
          final List<Node> revisions = history(session, edits);
          for (int old = 1; old < revisions.size(); old++) {
            for (int recent = old + 1; recent <= revisions.size(); recent++) {
              final String tree = answer(session, old, recent, true);
              final String context = "revisions " + old + " and " + recent;
              assertEquals(expected(revisions.get(old - 1), revisions.get(recent - 1)), actual(tree), context);
              assertEquals(withoutDiff(answer(session, old, recent, false)), root(tree), context);
            }
          }
        }
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(directory);
    }
  }

  @Provide
  Arbitrary<List<Edit>> edits() {
    final Arbitrary<Integer> choice = Arbitraries.integers().between(0, 1_000);
    return Combinators.combine(Arbitraries.of(Action.class), choice, choice, Arbitraries.integers().between(-2, 2))
                      .as(Edit::new)
                      .list();
  }

  private static List<Node> history(final JsonResourceSession session, final List<Edit> edits) {
    final List<Node> revisions = new ArrayList<>();
    try (var writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      final Node root = new Node(writer.getNodeKey(), null, new ArrayList<>());
      insert(writer, root, 0, 0);
      insert(writer, root, 1, null);
      insert(writer, root, 2, 1);
      writer.commit();
      revisions.add(root.frozen());
      for (final Edit edit : edits) {
        final List<Node> parents = new ArrayList<>();
        arrays(root, parents);
        final Node parent = parents.get(edit.target() % parents.size());
        final int places = parent.children().size();
        switch (edit.action()) {
          case INSERT_NUMBER -> insert(writer, parent, edit.position() % (places + 1), edit.value());
          case INSERT_ARRAY -> insert(writer, parent, edit.position() % (places + 1), null);
          case UPDATE -> {
            if (places > 0) {
              final int index = edit.position() % places;
              final Node child = parent.children().get(index);
              if (child.value() != null) {
                writer.moveTo(child.key());
                writer.setNumberValue(edit.value());
                parent.children().set(index, child.withValue(edit.value()));
              }
            }
          }
          case DELETE -> {
            if (places > 0) {
              writer.moveTo(parent.children().remove(edit.position() % places).key());
              writer.remove();
            }
          }
          case COMMIT -> {
            writer.commit();
            revisions.add(root.frozen());
          }
          default -> throw new AssertionError();
        }
      }
      writer.commit();
      revisions.add(root.frozen());
    }
    return revisions;
  }

  private static void insert(final JsonNodeTrx writer, final Node parent, final int index, final Integer value) {
    final boolean first = index == 0;
    writer.moveTo(first
        ? parent.key()
        : parent.children().get(index - 1).key());
    if (value == null) {
      if (first) {
        writer.insertArrayAsFirstChild();
      } else {
        writer.insertArrayAsRightSibling();
      }
    } else if (first) {
      writer.insertNumberValueAsFirstChild(value);
    } else {
      writer.insertNumberValueAsRightSibling(value);
    }
    parent.children().add(index, new Node(writer.getNodeKey(), value, new ArrayList<>()));
  }

  private static void arrays(final Node node, final List<Node> arrays) {
    if (node.value() == null) {
      arrays.add(node);
      for (final Node child : node.children()) {
        arrays(child, arrays);
      }
    }
  }

  private static String answer(final JsonResourceSession session, final int old, final int recent, final boolean tree) {
    final var output = new ByteArrayOutputStream();
    try (var before = session.beginNodeReadOnlyTrx(old); var after = session.beginNodeReadOnlyTrx(recent)) {
      final var serializer = new DiffReadSerializer(before, after, "db", "r", 0, false, -1, false, -1, false,
          Long.MAX_VALUE, 1_000_000, Integer.MAX_VALUE, false, output, new DiffReadWork(() -> false, null));
      if (tree) {
        // By name, so that this class also compiles, and then fails, before the form exists (CONV-308).
        DiffReadSerializer.class.getMethod("serializeTree").invoke(serializer);
      } else {
        serializer.serialize();
      }
    } catch (final ReflectiveOperationException missing) {
      throw new AssertionError(missing);
    }
    return output.toString(StandardCharsets.UTF_8);
  }

  /** The bytes of the {@code root} member: it is followed by {@code totalChanges} (REST-312). */
  private static String root(final String tree) {
    final int start = tree.indexOf("\"root\":") + "\"root\":".length();
    return tree.substring(start, tree.lastIndexOf(",\"totalChanges\":"));
  }

  /** The annotated body without its last member, {@code diff} (REST-301). */
  private static String withoutDiff(final String annotated) {
    return annotated.substring(0, annotated.lastIndexOf(",\"diff\":")) + "}";
  }

  private static String actual(final String tree) {
    final JsonObject answer = JsonParser.parseString(tree).getAsJsonObject();
    assertEquals("sirix-diff-tree", answer.get("format").getAsString());
    assertEquals(1, answer.get("version").getAsInt());
    assertEquals("db", answer.get("database").getAsString());
    assertEquals("r", answer.get("resource").getAsString());
    assertTrue(answer.get("old-revision").getAsInt() < answer.get("new-revision").getAsInt());
    final JsonObject counts = answer.getAsJsonObject("totalChangeCounts");
    final StringBuilder text = new StringBuilder("total ").append(answer.get("totalChanges").getAsInt());
    counts(counts, text).append('\n');
    render(answer.getAsJsonObject("root"), 0, text);
    return text.toString();
  }

  private static StringBuilder counts(final JsonObject counts, final StringBuilder text) {
    for (final String type : new String[] {"inserted", "updated", "deleted", "replaced"}) {
      text.append(' ').append(counts.get(type).getAsInt());
    }
    return text;
  }

  private static void render(final JsonObject record, final int depth, final StringBuilder text) {
    final JsonObject metadata = record.getAsJsonObject("metadata");
    line(text, depth, metadata.get("nodeKey").getAsLong(), metadata.get("change").getAsString());
    text.append(" changes ").append(metadata.get("changes").getAsInt());
    counts(metadata.getAsJsonObject("changeCounts"), text);
    text.append(" mods ").append(metadata.get("mods").getAsInt());
    text.append(" descs ").append(metadata.get("descs").getAsInt());
    text.append(" size ").append(number(metadata, "size")).append('/').append(number(metadata, "oldSize"));
    final JsonElement value = record.get("value");
    if (value.isJsonArray()) {
      text.append('\n');
      for (final JsonElement child : value.getAsJsonArray()) {
        render(child.getAsJsonObject(), depth + 1, text);
      }
    } else {
      text.append(" = ").append(value.getAsInt()).append(" was ").append(number(metadata, "oldValue")).append('\n');
    }
  }

  private static String number(final JsonObject metadata, final String field) {
    return metadata.has(field)
        ? metadata.get(field).getAsString()
        : "-";
  }

  private static void line(final StringBuilder text, final int depth, final long key, final String change) {
    text.append("  ".repeat(depth)).append(key).append(' ').append(change);
  }

  private static String expected(final Node old, final Node recent) {
    final StringBuilder body = new StringBuilder();
    final Below below = retained(old, recent, 0, body);
    final StringBuilder text = new StringBuilder("total ").append(below.changes());
    return counts(below, text).append('\n').append(body).toString();
  }

  private static StringBuilder counts(final Below below, final StringBuilder text) {
    for (final int count : below.counts) {
      text.append(' ').append(count);
    }
    return text;
  }

  /** Renders a retained node with everything REST-303 shows below it and returns what lies below. */
  private static Below retained(final Node old, final Node recent, final int depth, final StringBuilder text) {
    final StringBuilder records = new StringBuilder();
    final Below below = children(old, recent, depth, records);
    final boolean updated = recent.value() != null && !recent.value().equals(old.value());
    line(text, depth, recent.key(), updated
        ? "updated"
        : "unchanged");
    measures(text, below, String.valueOf(recent.size()), String.valueOf(old.size()));
    if (recent.value() == null) {
      text.append('\n');
      if (below.changes() > 0 || depth == 0) {
        text.append(records);
      }
    } else {
      text.append(" = ")
          .append(recent.value())
          .append(" was ")
          .append(updated
              ? old.value()
              : "-")
          .append('\n');
    }
    if (updated) {
      below.counts[UPDATED]++;
      below.mods++;
    }
    return below;
  }

  /**
   * The gaps of REST-302 clause 5 between the children both revisions share, which never move here.
   */
  private static Below children(final Node old, final Node recent, final int depth, final StringBuilder text) {
    final Set<Long> kept = new HashSet<>();
    for (final Node child : old.children()) {
      kept.add(child.key());
    }
    final Set<Long> present = new HashSet<>();
    for (final Node child : recent.children()) {
      present.add(child.key());
    }
    kept.retainAll(present);

    final Below below = new Below();
    int from = 0;
    int to = 0;
    while (true) {
      final List<Node> deleted = new ArrayList<>();
      while (from < old.children().size() && !kept.contains(old.children().get(from).key())) {
        deleted.add(old.children().get(from++));
      }
      final List<Node> inserted = new ArrayList<>();
      while (to < recent.children().size() && !kept.contains(recent.children().get(to).key())) {
        inserted.add(recent.children().get(to++));
      }
      final int pairs = Math.min(deleted.size(), inserted.size());
      for (int pair = 0; pair < pairs; pair++) {
        entry(deleted.get(pair), "replaced-old", null, true, depth, below, text);
        entry(inserted.get(pair), "replaced-new", deleted.get(pair), false, depth, below, text);
        below.counts[REPLACED]++;
      }
      for (final Node ghost : deleted.subList(pairs, deleted.size())) {
        entry(ghost, "deleted", null, true, depth, below, text);
        below.counts[DELETED]++;
      }
      for (final Node added : inserted.subList(pairs, inserted.size())) {
        entry(added, "inserted", null, false, depth, below, text);
        below.counts[INSERTED]++;
      }
      if (from == old.children().size()) {
        return below;
      }
      below.add(retained(old.children().get(from++), recent.children().get(to++), depth + 1, text));
      below.descs++;
    }
  }

  private static void entry(final Node node, final String change, final Node replaced, final boolean ghost,
      final int depth, final Below below, final StringBuilder text) {
    final Below inherited = new Below();
    inherited.mods = node.size() - 1;
    inherited.descs = node.size() - 1;
    line(text, depth + 1, node.key(), change);
    final String size = String.valueOf(node.size());
    measures(text, inherited, ghost
        ? "-"
        : size,
        ghost
            ? size
            : "-");
    if (node.value() != null) {
      final Integer was = ghost
          ? node.value()
          : replaced == null
              ? null
              : replaced.value();
      text.append(" = ")
          .append(node.value())
          .append(" was ")
          .append(was == null
              ? "-"
              : was);
    }
    text.append('\n');
    below.mods += node.size();
    below.descs += node.size();
  }

  private static void measures(final StringBuilder text, final Below below, final String size, final String oldSize) {
    text.append(" changes ").append(below.changes());
    counts(below, text);
    text.append(" mods ").append(below.mods).append(" descs ").append(below.descs);
    text.append(" size ").append(size).append('/').append(oldSize);
  }
}
