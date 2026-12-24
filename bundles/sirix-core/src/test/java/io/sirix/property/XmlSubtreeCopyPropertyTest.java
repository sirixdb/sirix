package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.LongFunction;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-303: a random XML tree built through the update API equals its copy node by node, for every
 * insert position, within one resource and between two, from the head and from an older revision
 * whose tree is gone from the head. The copy also leaves every stored rolling hash of the target
 * correct.
 */
class XmlSubtreeCopyPropertyTest {

  private static final String[] RESOURCES = {"source", "other"};

  private enum Position {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  /** A node of the tree to build. Adjacent texts merge when they are inserted. */
  private sealed interface Tree {
  }

  private record Element(QNm name, List<QNm> namespaces, List<Attribute> attributes,
      List<Tree> children) implements Tree {
  }

  private record Attribute(QNm name, String value) {
  }

  private record Text(String value) implements Tree {
  }

  private record Comment(String value) implements Tree {
  }

  private record Instruction(String target, String data) implements Tree {
  }

  @Property(tries = 60)
  void aCopyEqualsItsSource(@ForAll("elements") final Tree tree, @ForAll final Position position,
      @ForAll final boolean betweenResources, @ForAll final boolean olderRevision) {
    final Path directory = temporaryDirectory();
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      try (final var database = Databases.openXmlDatabase(directory)) {
        for (final String resource : RESOURCES) {
          database.createResource(ResourceConfiguration.newBuilder(resource).hashType(HashType.ROLLING).build());
        }
        final XmlResourceSession source = database.beginResourceSession(RESOURCES[0]);
        final XmlResourceSession target = betweenResources
            ? database.beginResourceSession(RESOURCES[1])
            : source;
        final long treeKey = build(source, tree);
        if (betweenResources) {
          build(target, new Text("unrelated"));
        }
        if (olderRevision) {
          remove(source, treeKey);
        }
        copyAndCompare(source, treeKey, target, position);
      }
    } finally {
      discard(directory);
    }
  }

  private static void copyAndCompare(final XmlResourceSession source, final long treeKey,
      final XmlResourceSession target, final Position position) {
    try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(1);
        final XmlNodeTrx writer = target.beginNodeTrx()) {
      final List<String> expected = describe(reader, treeKey);
      moveToAnchor(writer);
      final long copy = switch (position) {
        case FIRST_CHILD -> writer.copySubtreeAsFirstChild(reader).getNodeKey();
        case LEFT_SIBLING -> writer.copySubtreeAsLeftSibling(reader).getNodeKey();
        case RIGHT_SIBLING -> writer.copySubtreeAsRightSibling(reader).getNodeKey();
      };
      assertEquals(expected, describe(writer, copy));
      writer.commit();
      try (final XmlNodeReadOnlyTrx committed = target.beginNodeReadOnlyTrx()) {
        assertEquals(expected, describe(committed, copy));
        final LongFunction<DataRecord> records =
            key -> committed.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
        assertStoredHashesEqualFullRehash(records, "after the copy");
      }
    }
  }

  /** Writes {@code <root><anchor/>tree</root>} as revision 1 and returns the key of the tree. */
  private static long build(final XmlResourceSession session, final Tree tree) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("root"));
      writer.insertElementAsFirstChild(new QNm("anchor"));
      insert(writer, tree, false);
      final long key = writer.getNodeKey();
      writer.commit();
      return key;
    }
  }

  private static void moveToAnchor(final XmlNodeTrx writer) {
    assertTrue(writer.moveToDocumentRoot());
    assertTrue(writer.moveToFirstChild());
    assertTrue(writer.moveToFirstChild());
    assertEquals("anchor", writer.getName().getLocalName());
  }

  private static void remove(final XmlResourceSession session, final long key) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(writer.moveTo(key));
      writer.remove();
      writer.commit();
    }
  }

  /**
   * Inserts a tree as first child or right sibling of the cursor and leaves the cursor on its root.
   */
  private static void insert(final XmlNodeTrx writer, final Tree tree, final boolean asFirstChild) {
    switch (tree) {
      case final Text text -> {
        if (asFirstChild) {
          writer.insertTextAsFirstChild(text.value());
        } else {
          writer.insertTextAsRightSibling(text.value());
        }
      }
      case final Comment comment -> {
        if (asFirstChild) {
          writer.insertCommentAsFirstChild(comment.value());
        } else {
          writer.insertCommentAsRightSibling(comment.value());
        }
      }
      case final Instruction instruction -> {
        if (asFirstChild) {
          writer.insertPIAsFirstChild(instruction.target(), instruction.data());
        } else {
          writer.insertPIAsRightSibling(instruction.target(), instruction.data());
        }
      }
      case final Element element -> {
        if (asFirstChild) {
          writer.insertElementAsFirstChild(element.name());
        } else {
          writer.insertElementAsRightSibling(element.name());
        }
        for (final QNm namespace : element.namespaces()) {
          writer.insertNamespace(namespace, Movement.TOPARENT);
        }
        for (final Attribute attribute : element.attributes()) {
          writer.insertAttribute(attribute.name(), attribute.value(), Movement.TOPARENT);
        }
        final long key = writer.getNodeKey();
        boolean first = true;
        for (final Tree child : element.children()) {
          insert(writer, child, first);
          first = false;
        }
        assertTrue(writer.moveTo(key));
      }
    }
  }

  @Provide
  Arbitrary<Tree> elements() {
    return element(3);
  }

  private static Arbitrary<Tree> element(final int depth) {
    final Arbitrary<List<Tree>> children = depth == 0
        ? leaf().list().ofMaxSize(3)
        : Arbitraries.frequencyOf(Tuple.of(3, leaf()), Tuple.of(2, Arbitraries.lazy(() -> element(depth - 1))))
                     .list()
                     .ofMaxSize(5);
    final Arbitrary<List<QNm>> namespaces =
        Combinators.combine(Arbitraries.of("", "p", "q"), Arbitraries.of("urn:a", "urn:b"))
                   .as((prefix, uri) -> new QNm(uri, prefix, ""))
                   .list()
                   .ofMaxSize(3)
                   .uniqueElements(QNm::getPrefix);
    final Arbitrary<List<Attribute>> attributes =
        Combinators.combine(name(), value()).as(Attribute::new).list().ofMaxSize(6).uniqueElements(Attribute::name);
    return Combinators.combine(name(), namespaces, attributes, children).as(Element::new);
  }

  private static Arbitrary<Tree> leaf() {
    final Arbitrary<Tree> text = value().filter(value -> !value.isEmpty()).map(Text::new);
    final Arbitrary<Tree> comment = value().map(Comment::new);
    final Arbitrary<Tree> instruction =
        Combinators.combine(Arbitraries.of("t", "target"), value()).as(Instruction::new);
    return Arbitraries.oneOf(text, comment, instruction);
  }

  private static Arbitrary<QNm> name() {
    return Combinators.combine(Arbitraries.of("", "p", "q"), Arbitraries.of("urn:a", "urn:b"),
        Arbitraries.of("a", "b", "zeta", "alpha", "omega", "x-y.z"))
                      .as((prefix, uri, local) -> prefix.isEmpty()
                          ? new QNm(local)
                          : new QNm(uri, prefix, local));
  }

  /** White space of all kinds, markup characters and characters outside ASCII and the BMP. */
  private static Arbitrary<String> value() {
    return Arbitraries.of(" ", "  ", "\t", "\n", "\r", "\u00a0", "a", "b c", "&", "&amp;", "<", ">", "\"", "'", "]]>",
        "\u00e9", "\ud83d\ude00").list().ofMaxSize(6).map(parts -> String.join("", parts));
  }

  private static void discard(final Path directory) {
    Databases.removeDatabase(directory);
    try {
      Files.deleteIfExists(directory.getParent());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("xml-copy-property").resolve("database");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
