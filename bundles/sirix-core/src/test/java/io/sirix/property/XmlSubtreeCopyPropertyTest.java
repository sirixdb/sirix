package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.node.xml.XmlTrees;
import io.sirix.access.node.xml.XmlTrees.Place;
import io.sirix.access.node.xml.XmlTrees.Tree;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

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
          build(target, new XmlTrees.Text("unrelated"));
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
      XmlTrees.insert(writer, tree, Place.RIGHT_SIBLING);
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

  @Provide
  Arbitrary<Tree> elements() {
    return XmlTrees.elements();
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
