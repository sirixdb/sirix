package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.node.xml.XmlTrees;
import io.sirix.access.node.xml.XmlTrees.Element;
import io.sirix.access.node.xml.XmlTrees.Place;
import io.sirix.access.node.xml.XmlTrees.Tree;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;

import javax.xml.stream.XMLEventReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-308: a random tree that reaches a resource by any route of the Java API is stored node by
 * node as that route defines, and what the serializer writes of it is read back as the same nodes
 * by a parser that is not part of SirixDB.
 */
class XmlRoundTripPropertyTest {

  private static final String RESOURCE = "resource";

  private static final Tree ANCHOR = element("anchor", List.of());

  /** The calls that take or move nodes. Each leaves the tree at a known place of the document. */
  private enum NodeRoute {
    INSERT_FIRST_CHILD, INSERT_LEFT_SIBLING, INSERT_RIGHT_SIBLING, MOVE_TO_FIRST_CHILD, MOVE_TO_LEFT_SIBLING, MOVE_TO_RIGHT_SIBLING, REPLACE_WITH_COPY
  }

  /** The calls that read XML text. */
  private enum ImportRoute {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING, REPLACE, SHREDDER
  }

  /** What may stand before the root element of a string without changing its characters. */
  private enum Prolog {
    NONE(""), UTF_8("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"), LATIN_1(
        "<?xml version='1.0' encoding='ISO-8859-1'?>"), UTF_16(
            "<?xml version='1.0' encoding='UTF-16'?>"), BYTE_ORDER_MARK("\ufeff");

    private final String text;

    Prolog(final String text) {
      this.text = text;
    }
  }

  private static Path directory;

  @BeforeContainer
  static void createDatabase() throws IOException {
    directory = Files.createTempDirectory("xml-round-trip-property").resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
  }

  @AfterContainer
  static void removeDatabase() throws IOException {
    Databases.removeDatabase(directory);
    Files.deleteIfExists(directory.getParent());
  }

  @Provide
  Arbitrary<Tree> trees() {
    return XmlTrees.boundElements();
  }

  @Verifies("JAPI-308")
  @Property(tries = 150)
  void nodesInsertedMovedOrCopiedAreWrittenAndReadBack(@ForAll("trees") final Tree tree,
      @ForAll final NodeRoute route) {
    onResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        XmlTrees.insert(writer, ANCHOR, Place.FIRST_CHILD);
        final long anchor = writer.getNodeKey();
        final Tree expected = store(session, writer, anchor, tree, route);
        writer.commit();
        assertStoredAndWritten(session, expected);
      }
    });
  }

  /**
   * Brings the tree into {@code <root><anchor/></root>} and answers what the root element then is.
   */
  private static Tree store(final XmlResourceSession session, final XmlNodeTrx writer, final long anchor,
      final Tree tree, final NodeRoute route) {
    return switch (route) {
      case INSERT_FIRST_CHILD -> {
        XmlTrees.insert(writer, tree, Place.FIRST_CHILD);
        yield root(element("anchor", List.of(tree)));
      }
      case INSERT_LEFT_SIBLING -> {
        XmlTrees.insert(writer, tree, Place.LEFT_SIBLING);
        yield root(tree, ANCHOR);
      }
      case INSERT_RIGHT_SIBLING -> {
        XmlTrees.insert(writer, tree, Place.RIGHT_SIBLING);
        yield root(ANCHOR, tree);
      }
      case MOVE_TO_FIRST_CHILD -> {
        XmlTrees.insert(writer, tree, Place.RIGHT_SIBLING);
        final long moved = writer.getNodeKey();
        writer.moveTo(anchor);
        writer.moveSubtreeToFirstChild(moved);
        yield root(element("anchor", List.of(tree)));
      }
      case MOVE_TO_LEFT_SIBLING -> {
        XmlTrees.insert(writer, tree, Place.RIGHT_SIBLING);
        final long moved = writer.getNodeKey();
        writer.moveTo(anchor);
        writer.moveSubtreeToLeftSibling(moved);
        yield root(tree, ANCHOR);
      }
      case MOVE_TO_RIGHT_SIBLING -> {
        XmlTrees.insert(writer, tree, Place.FIRST_CHILD);
        final long moved = writer.getNodeKey();
        writer.moveTo(anchor);
        writer.moveSubtreeToRightSibling(moved);
        yield root(ANCHOR, tree);
      }
      case REPLACE_WITH_COPY -> {
        XmlTrees.insert(writer, tree, Place.RIGHT_SIBLING);
        final long source = writer.getNodeKey();
        writer.commit();
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          reader.moveTo(source);
          writer.moveTo(anchor);
          writer.replaceNode(reader);
        }
        yield root(tree, tree);
      }
    };
  }

  @Verifies("JAPI-308")
  @Verifies("JAPI-309")
  @Property(tries = 150)
  void importedTextIsWrittenAndReadBack(@ForAll("trees") final Tree tree, @ForAll final ImportRoute route,
      @ForAll final Prolog prolog) {
    final String xml = XmlTrees.toXml(tree);
    final Tree parsed = XmlTrees.asWritten(tree);
    assertEquals(XmlTrees.inScope(parsed, Map.of()), XmlTrees.inScope(XmlTrees.parse(xml), Map.of()),
        "the text of the test itself");
    final Tree imported = XmlTrees.asImported(parsed);
    onResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        XmlTrees.insert(writer, ANCHOR, Place.FIRST_CHILD);
        final XMLEventReader reader = XmlShredder.createStringReader(prolog.text + xml);
        final Tree expected = switch (route) {
          case FIRST_CHILD -> {
            writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
            yield root(element("anchor", List.of(imported)));
          }
          case LEFT_SIBLING -> {
            writer.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
            yield root(imported, ANCHOR);
          }
          case RIGHT_SIBLING -> {
            writer.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
            yield root(ANCHOR, imported);
          }
          case REPLACE -> {
            writer.replaceNode(reader);
            yield root(imported);
          }
          case SHREDDER -> {
            writer.moveToParent();
            writer.remove();
            new XmlShredder.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).build().call();
            yield imported;
          }
        };
        writer.commit();
        assertStoredAndWritten(session, expected);
      }
    });
  }

  private static void assertStoredAndWritten(final XmlResourceSession session, final Tree expected) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertTrue(reader.moveToFirstChild());
      assertEquals(XmlTrees.inScope(XmlTrees.joined(expected), Map.of()),
          XmlTrees.inScope(XmlTrees.read(reader, reader.getNodeKey()), Map.of()), "stored");
    }
    final var written = new ByteArrayOutputStream();
    new XmlSerializer.XmlSerializerBuilder(session, written).build().call();
    assertEquals(XmlTrees.inScope(XmlTrees.asWritten(expected), Map.of()),
        XmlTrees.inScope(XmlTrees.parse(written.toString(StandardCharsets.UTF_8)), Map.of()), "written");
  }

  private static Tree root(final Tree... children) {
    return element("root", List.of(children));
  }

  private static Tree element(final String name, final List<Tree> children) {
    return new Element(new QNm(name), List.of(), List.of(), children);
  }

  private interface Body {
    void accept(XmlResourceSession session);
  }

  private static void onResource(final Body body) {
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        body.accept(session);
      } finally {
        database.removeResource(RESOURCE);
      }
    }
  }
}
