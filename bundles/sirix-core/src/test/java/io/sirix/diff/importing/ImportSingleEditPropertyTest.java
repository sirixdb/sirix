package io.sirix.diff.importing;

import io.sirix.api.NodeCursor;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Assume;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-309, clause 4: after one edit every other node has its key, its parent and its place in the
 * order. The documents hold few different values, so that most nodes have equals beside them and
 * elsewhere.
 */
@Verifies("JAPI-309")
final class ImportSingleEditPropertyTest {

  /** A value that no stored document holds. */
  private static final int FRESH = 9;

  private enum Edit {
    CHANGE, INSERT, REPEAT, REMOVE
  }

  /** An element, array or object with children, or a value. */
  private static final class Tree {

    private final boolean object;

    private final boolean isValue;

    private final List<Tree> children;

    private final String name;

    private int value;

    private Tree(final boolean object, final @Nullable List<Tree> children, final String name, final int value) {
      this.object = object;
      this.isValue = children == null;
      this.children = children == null
          ? List.of()
          : children;
      this.name = name;
      this.value = value;
    }

    private static Tree value(final Random random, final int value) {
      return new Tree(false, null, name(random), value);
    }

    private static Tree random(final Random random, final int depth) {
      if (depth == 0 || random.nextInt(3) == 0) {
        return value(random, random.nextInt(3));
      }
      final List<Tree> children = new ArrayList<>();
      for (int i = random.nextInt(5); i > 0; i--) {
        // Often the one before once more.
        children.add(children.isEmpty() || random.nextBoolean()
            ? random(random, depth - 1)
            : children.getLast().copy());
      }
      return new Tree(random.nextBoolean(), children, name(random), 0);
    }

    private static String name(final Random random) {
      return random.nextInt(4) == 0
          ? "q"
          : "p";
    }

    private Tree copy() {
      return new Tree(object, isValue
          ? null
          : children.stream().map(Tree::copy).collect(Collectors.toCollection(ArrayList::new)), name, value);
    }

    /** All nodes with children, or all values, with the way to them from the root. */
    private void collect(final boolean values, final List<Tree> way, final List<List<Tree>> ways) {
      final List<Tree> own = new ArrayList<>(way);
      own.add(this);
      if (values == isValue) {
        ways.add(own);
      }
      children.forEach(child -> child.collect(values, own, ways));
    }

    private String xml() {
      final String content = isValue
          ? Integer.toString(value)
          : children.stream().map(Tree::xml).collect(Collectors.joining());
      return content.isEmpty()
          ? "<" + name + "/>"
          : "<" + name + ">" + content + "</" + name + ">";
    }

    private String json() {
      if (isValue) {
        return Integer.toString(value);
      }
      final StringBuilder text = new StringBuilder(object
          ? "{"
          : "[");
      for (int i = 0; i < children.size(); i++) {
        text.append(i == 0
            ? ""
            : ",")
            .append(object
                ? "\"m" + i + "\":"
                : "")
            .append(children.get(i).json());
      }
      return text.append(object
          ? '}'
          : ']').toString();
    }

    private String text(final boolean xml) {
      return xml
          ? xml()
          : json();
    }
  }

  @Property(tries = 400)
  void everyOtherNodeStaysWhereItIs(@ForAll final long seed, @ForAll final Edit edit, @ForAll final boolean xml)
      throws IOException {
    final Random random = new Random(seed);
    final Tree stored = new Tree(false, new ArrayList<>(), "l", 0);
    for (int i = 1 + random.nextInt(4); i > 0; i--) {
      stored.children.add(Tree.random(random, 3));
    }
    final Tree imported = stored.copy();
    edit(random, imported, edit, xml);

    final List<List<String>> nodes = load(xml, stored.text(xml), imported.text(xml));
    final List<String> before = nodes.getFirst();
    final List<String> after = nodes.getLast();
    switch (edit) {
      case CHANGE -> assertEquals(before, after);
      case INSERT, REPEAT -> assertInOrder(before, after);
      case REMOVE -> assertInOrder(after, before);
    }
  }

  private static void edit(final Random random, final Tree document, final Edit edit, final boolean xml) {
    final List<List<Tree>> ways = new ArrayList<>();
    document.collect(edit == Edit.CHANGE, List.of(), ways);
    if (edit != Edit.INSERT && edit != Edit.CHANGE) {
      ways.removeIf(way -> way.getLast().children.isEmpty());
    }
    if (edit != Edit.CHANGE && !xml) {
      // Another member would change the names of those behind it.
      ways.removeIf(way -> way.getLast().object);
    }
    Assume.that(!ways.isEmpty());
    final List<Tree> way = ways.get(random.nextInt(ways.size()));
    final Tree target = way.getLast();
    switch (edit) {
      case CHANGE -> target.value = FRESH;
      case INSERT -> target.children.add(random.nextInt(target.children.size() + 1), Tree.value(random, FRESH));
      case REPEAT -> target.children.add(random.nextInt(target.children.size() + 1),
          target.children.get(random.nextInt(target.children.size())).copy());
      case REMOVE -> {
        final String removed = target.children.remove(random.nextInt(target.children.size())).text(xml);
        // What is left can be equal to a part of what was removed: then clause 1 decides.
        Assume.that(way.stream().noneMatch(node -> removed.contains(node.text(xml))));
      }
    }
  }

  private static void assertInOrder(final List<String> part, final List<String> whole) {
    int next = 0;
    for (final String node : whole) {
      if (next < part.size() && part.get(next).equals(node)) {
        next++;
      }
    }
    assertTrue(next == part.size(), () -> part + " is not in " + whole);
  }

  /** The nodes with their parents, in document order, before and after the import. */
  private static List<List<String>> load(final boolean xml, final String stored, final String imported)
      throws IOException {
    final Path directory = Files.createTempDirectory("single-edit");
    final List<NodeCursor> cursor = new ArrayList<>();
    final List<List<String>> nodes = new ArrayList<>();
    try {
      final Runnable afterwards = () -> nodes.add(nodes(cursor.getFirst()));
      if (xml) {
        ImportFixture.xml(directory, VersioningType.SLIDING_SNAPSHOT, stored, imported, writer -> {
          cursor.add(writer);
          nodes.add(nodes(writer));
          return writer;
        }, reader -> reader, afterwards);
      } else {
        ImportFixture.json(directory, VersioningType.SLIDING_SNAPSHOT, stored, imported, writer -> {
          cursor.add(writer);
          nodes.add(nodes(writer));
          return writer;
        }, reader -> reader, afterwards);
      }
    } finally {
      Files.deleteIfExists(directory);
    }
    return nodes;
  }

  private static List<String> nodes(final NodeCursor cursor) {
    final List<String> nodes = new ArrayList<>();
    cursor.moveToDocumentRoot();
    addChildren(cursor, nodes);
    cursor.moveToDocumentRoot();
    return nodes;
  }

  private static void addChildren(final NodeCursor cursor, final List<String> nodes) {
    final long parent = cursor.getNodeKey();
    for (boolean more = cursor.moveToFirstChild(); more; more = cursor.moveToRightSibling()) {
      final long node = cursor.getNodeKey();
      nodes.add(parent + "/" + node);
      addChildren(cursor, nodes);
      cursor.moveTo(node);
    }
  }
}
