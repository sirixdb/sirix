package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.xml.XmlStoredDeweyIds;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.path.summary.PathSummaryOracle;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-304: an XML document has at most one root element, whichever call makes an element a child
 * of the document node. Every document below is a list of its top-level nodes: {@code r} is the
 * root element {@code <r><a><b/></a>t<d/></r>}, {@code c} a comment, {@code p} a processing
 * instruction and {@code t} a text.
 */
@Verifies("JAPI-304")
final class XmlSingleRootElementTest {

  private static final String TARGET = "target";
  private static final String SOURCE = "source";
  private static final String ROOT = "<r><a><b/></a>t<d/></r>";
  private static final QNm SECOND = new QNm("second");

  /** The calls that make a new element a child of the document node. */
  private enum Insertion {
    SINGLE_NODE {
      @Override
      void run(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source, final InsertPosition position) {
        switch (position) {
          case AS_FIRST_CHILD -> writer.insertElementAsFirstChild(SECOND);
          case AS_LEFT_SIBLING -> writer.insertElementAsLeftSibling(SECOND);
          case AS_RIGHT_SIBLING -> writer.insertElementAsRightSibling(SECOND);
          default -> throw new IllegalArgumentException(position.name());
        }
      }
    },
    COPY {
      @Override
      void run(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source, final InsertPosition position) {
        switch (position) {
          case AS_FIRST_CHILD -> writer.copySubtreeAsFirstChild(source);
          case AS_LEFT_SIBLING -> writer.copySubtreeAsLeftSibling(source);
          case AS_RIGHT_SIBLING -> writer.copySubtreeAsRightSibling(source);
          default -> throw new IllegalArgumentException(position.name());
        }
      }
    },
    SHREDDER {
      @Override
      void run(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source, final InsertPosition position) {
        new XmlShredder.Builder(writer, XmlShredder.createStringReader("<second/>"), position).build().call();
        writer.moveTo(writer.getMaxNodeKey());
      }
    };

    abstract void run(XmlNodeTrx writer, XmlNodeReadOnlyTrx source, InsertPosition position);
  }

  /** The three moves. */
  private enum Move {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING;

    void run(final XmlNodeTrx writer, final long moved) {
      switch (this) {
        case FIRST_CHILD -> writer.moveSubtreeToFirstChild(moved);
        case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(moved);
        case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(moved);
        default -> throw new IllegalArgumentException(name());
      }
    }
  }

  @TempDir
  Path directory;

  private Database<XmlResourceSession> database;

  @BeforeEach
  void createDatabase() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    database = Databases.openXmlDatabase(directory.resolve("db"));
    for (final String name : List.of(TARGET, SOURCE)) {
      database.createResource(
          ResourceConfiguration.newBuilder(name).useDeweyIDs(true).hashType(HashType.ROLLING).build());
    }
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(SECOND);
      writer.commit();
    }
  }

  @AfterEach
  void closeDatabase() {
    database.close();
  }

  /** Clauses 1 to 3: every place beside and before every top-level node, with a root element. */
  @ParameterizedTest
  @EnumSource(Insertion.class)
  void aSecondRootElementIsRefusedAtEveryPlace(final Insertion insertion) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE);
        final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(source.moveToFirstChild());
      for (final String children : List.of("r", "cr", "rc", "pr", "rp", "tr", "rt", "cprpc")) {
        write(writer, children);
        final List<String> document = describe(writer, 0L);
        final List<Long> anchors = topLevelNodes(writer);
        anchors.add(0L);
        for (final long anchor : anchors) {
          for (final InsertPosition position : positions(anchor)) {
            final String when = position + " at " + anchor + " of " + children;
            assertTrue(writer.moveTo(anchor));
            assertThrows(IllegalStateException.class, () -> insertion.run(writer, source, position), when);
            assertEquals(anchor, writer.getNodeKey(), when);
            assertEquals(document, describe(writer, 0L), when);
          }
        }
        assertSound(writer, children);
        writer.commit();
        assertEquals(document, describe(writer, 0L), "the transaction goes on");
      }
    }
  }

  /** Clause 1: without a root element an element is accepted at every place, whatever is there. */
  @ParameterizedTest
  @EnumSource(Insertion.class)
  void aRootElementIsAcceptedAtEveryPlaceOfADocumentWithoutOne(final Insertion insertion) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE);
        final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(source.moveToFirstChild());
      for (final String children : List.of("", "c", "p", "cp", "cpc")) {
        for (int anchor = 0; anchor <= children.length(); anchor++) {
          for (final InsertPosition position : positions(anchor)) {
            final String when = position + " at " + anchor + " of " + children;
            write(writer, children);
            final List<Long> expected = topLevelNodes(writer);
            final int index = switch (position) {
              case AS_FIRST_CHILD -> 0;
              case AS_LEFT_SIBLING -> anchor - 1;
              case AS_RIGHT_SIBLING -> anchor;
              default -> throw new IllegalArgumentException(position.name());
            };
            assertTrue(writer.moveTo(anchor == 0
                ? 0L
                : expected.get(anchor - 1)));

            insertion.run(writer, source, position);

            assertEquals(SECOND, writer.getName(), when);
            expected.add(index, writer.getNodeKey());
            assertEquals(expected, topLevelNodes(writer), when);
            assertSound(writer, when);
            assertTrue(writer.moveTo(expected.get(index)));
            assertThrows(IllegalStateException.class, () -> writer.insertElementAsRightSibling(SECOND), when);
            writer.commit();
          }
        }
      }
    }
  }

  /** Clauses 1 to 3: every element below the root element to every place beside the root element. */
  @ParameterizedTest
  @ValueSource(strings = {"r", "cr", "rc", "cprpc", "trt"})
  void aMoveCannotMakeASecondRootElement(final String children) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      write(writer, children);
      final List<String> document = describe(writer, 0L);
      final List<Long> below = elementsBelowTheRoot(writer);
      assertEquals(3, below.size());
      final List<Long> anchors = topLevelNodes(writer);
      for (final long anchor : anchors) {
        for (final long moved : below) {
          for (final Move move : List.of(Move.LEFT_SIBLING, Move.RIGHT_SIBLING)) {
            final String when = move + " of " + moved + " at " + anchor;
            assertTrue(writer.moveTo(anchor));
            // No move at all goes to the first place below the document node.
            final Class<? extends RuntimeException> refusal = move == Move.LEFT_SIBLING && anchor == anchors.getFirst()
                ? SirixUsageException.class
                : IllegalStateException.class;
            assertThrows(refusal, () -> move.run(writer, moved), when);
            assertEquals(anchor, writer.getNodeKey(), when);
            assertEquals(document, describe(writer, 0L), when);
          }
        }
      }
      for (final long moved : below) {
        assertTrue(writer.moveToDocumentRoot());
        assertThrows(SirixUsageException.class, () -> Move.FIRST_CHILD.run(writer, moved));
        assertEquals(document, describe(writer, 0L));
      }
      assertSound(writer, children);
      writer.commit();
    }
  }

  /** Clause 2: the root element keeps moving among the comments and instructions beside it. */
  @Test
  void theRootElementMovesAmongItsNeighbours() {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      write(writer, "cprpc");
      final List<Long> expected = topLevelNodes(writer);
      final long root = expected.get(2);
      for (final long anchor : List.of(expected.get(0), expected.get(4), expected.get(1), expected.get(3))) {
        for (final Move move : List.of(Move.RIGHT_SIBLING, Move.LEFT_SIBLING)) {
          if (move == Move.LEFT_SIBLING && anchor == expected.getFirst()) {
            continue;
          }
          assertTrue(writer.moveTo(anchor));
          move.run(writer, root);
          expected.remove(root);
          expected.add(expected.indexOf(anchor) + (move == Move.LEFT_SIBLING
              ? 0
              : 1), root);
          assertEquals(expected, topLevelNodes(writer), move + " at " + anchor);
          assertSound(writer, move + " at " + anchor);
        }
      }
      // What is no element still moves beside the root element.
      assertTrue(writer.moveTo(root));
      writer.insertCommentAsFirstChild("inner");
      final long comment = writer.getNodeKey();
      assertTrue(writer.moveTo(root));
      Move.RIGHT_SIBLING.run(writer, comment);
      expected.add(expected.indexOf(root) + 1, comment);
      assertEquals(expected, topLevelNodes(writer));
      writer.commit();
    }
  }

  /** Clause 2: a rename keeps the kind of every node, so the number of root elements too. */
  @Test
  void aRenameKeepsTheNumberOfRootElements() {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      write(writer, "cprpct");
      for (final long node : topLevelNodes(writer)) {
        assertTrue(writer.moveTo(node));
        final NodeKind kind = writer.getKind();
        try {
          writer.setName(new QNm("renamed"));
        } catch (final SirixUsageException refused) {
          assertTrue(kind != NodeKind.ELEMENT, "an element can be renamed");
        }
        assertTrue(writer.moveTo(node));
        assertEquals(kind, writer.getKind());
        assertEquals(1, rootElements(writer));
      }
      writer.commit();
    }
  }

  /** Clause 3: a refused call is no modification, so it commits nothing on its own. */
  @Test
  void aRefusedCallDoesNotCauseAnAutomaticCommit() {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx(3)) {
        writer.insertElementAsFirstChild(new QNm("r"));
        final long root = writer.getNodeKey();
        writer.insertElementAsFirstChild(new QNm("a"));
        final long inner = writer.getNodeKey();
        final int before = writer.getRevisionNumber();
        for (int i = 0; i < 10; i++) {
          assertTrue(writer.moveTo(root));
          assertThrows(IllegalStateException.class, () -> writer.insertElementAsLeftSibling(SECOND));
          assertThrows(IllegalStateException.class, () -> writer.insertElementAsRightSibling(SECOND));
          assertThrows(IllegalStateException.class, () -> writer.moveSubtreeToRightSibling(inner));
          assertTrue(writer.moveToDocumentRoot());
          assertThrows(IllegalStateException.class, () -> writer.insertElementAsFirstChild(SECOND));
          assertEquals(before, writer.getRevisionNumber());
        }
        writer.rollback();
      }
      assertEquals(0, session.getMostRecentRevisionNumber());
    }
  }

  /**
   * Clause 4: the root element gives way to another one, by an import and by a copy; an automatic
   * commit after every change publishes no revision with two root elements or with none.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  void theRootElementIsReplacedUnderAutomaticCommits(final int maxNodes) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE);
        final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx()) {
      assertTrue(source.moveToFirstChild());
      try (final XmlNodeTrx writer = maxNodes == 0
          ? session.beginNodeTrx()
          : session.beginNodeTrx(maxNodes)) {
        writer.insertElementAsFirstChild(new QNm("r"));
        for (int i = 0; i < 4; i++) {
          final long old = topLevelNodes(writer).get(0);
          assertTrue(writer.moveTo(old));
          writer.replaceNode(source);
          assertEquals(1, topLevelNodes(writer).size());
          assertTrue(writer.moveToDocumentRoot());
          assertTrue(writer.moveToFirstChild());
          assertEquals(SECOND, writer.getName());
          writer.replaceNode(XmlShredder.createStringReader("<n><i/><j/></n>"));
          assertEquals(1, topLevelNodes(writer).size());
          assertSound(writer, "replacement " + i);
        }
        writer.commit();
      }
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(1, rootElements(reader), "revision " + revision);
        }
      }
    }
  }

  /** Clause 4: a replacement that fails after the old root element is gone commits nothing. */
  @Test
  void aFailedReplacementOfTheRootElementCommitsNothing() {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      write(writer, "r");
      writer.commit();
      final List<String> document = describe(writer, 0L);
      assertTrue(writer.moveToFirstChild());
      assertThrows(RuntimeException.class, () -> writer.replaceNode(XmlShredder.createStringReader("<n><i></n>")));
      assertThrows(SirixUsageException.class, writer::commit);
      writer.rollback();
      assertEquals(document, describe(writer, 0L));
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
  }

  private static List<InsertPosition> positions(final long anchor) {
    return anchor == 0
        ? List.of(InsertPosition.AS_FIRST_CHILD)
        : List.of(InsertPosition.AS_LEFT_SIBLING, InsertPosition.AS_RIGHT_SIBLING);
  }

  /** Replaces the document's content by the top-level nodes that {@code children} names. */
  private static void write(final XmlNodeTrx writer, final String children) {
    for (final long node : topLevelNodes(writer)) {
      if (writer.moveTo(node)) {
        writer.remove();
      }
    }
    for (int i = children.length() - 1; i >= 0; i--) {
      assertTrue(writer.moveToDocumentRoot());
      switch (children.charAt(i)) {
        case 'r' -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(ROOT), XmlNodeTrx.Commit.No);
        case 'c' -> writer.insertCommentAsFirstChild("c" + i);
        case 'p' -> writer.insertPIAsFirstChild("p" + i, "v");
        case 't' -> {
          // No text is inserted as the first child of the document node: it goes beside a node below.
        }
        default -> throw new IllegalArgumentException(children);
      }
    }
    final List<Long> nodes = topLevelNodes(writer);
    for (int i = 0; i < children.length(); i++) {
      if (children.charAt(i) == 't') {
        final int texts = (int) children.substring(0, i).chars().filter(node -> node == 't').count();
        if (i - texts < nodes.size()) {
          assertTrue(writer.moveTo(nodes.get(i - texts)));
          writer.insertTextAsLeftSibling("t" + i);
        } else {
          assertTrue(writer.moveTo(nodes.getLast()));
          writer.insertTextAsRightSibling("t" + i);
        }
      }
    }
    assertEquals(children.length(), topLevelNodes(writer).size(), children);
  }

  private static List<Long> topLevelNodes(final XmlNodeReadOnlyTrx reader) {
    final List<Long> keys = new ArrayList<>();
    assertTrue(reader.moveToDocumentRoot());
    for (boolean child = reader.moveToFirstChild(); child; child = reader.moveToRightSibling()) {
      keys.add(reader.getNodeKey());
    }
    return keys;
  }

  private static int rootElements(final XmlNodeReadOnlyTrx reader) {
    int elements = 0;
    for (final long key : topLevelNodes(reader)) {
      assertTrue(reader.moveTo(key));
      if (reader.isElement()) {
        elements++;
      }
    }
    return elements;
  }

  private static List<Long> elementsBelowTheRoot(final XmlNodeReadOnlyTrx reader) {
    final List<Long> keys = new ArrayList<>();
    for (long key = 1; key <= reader.getMaxNodeKey(); key++) {
      if (reader.moveTo(key) && reader.isElement() && reader.getParentKey() != 0) {
        keys.add(key);
      }
    }
    return keys;
  }

  private static void assertSound(final XmlNodeTrx writer, final String when) {
    XmlStoredDeweyIds.assertFollowDocument(writer, when);
    PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, when);
  }
}
