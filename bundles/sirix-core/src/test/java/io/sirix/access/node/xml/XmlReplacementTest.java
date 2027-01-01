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
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.path.summary.PathSummaryOracle;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.XMLEvent;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * JAPI-314: a replacement is one change. The children of a node are modelled as a list of texts:
 * {@code <e/>} an element, {@code <!--c-->} a comment, {@code <?p x?>} a processing instruction and
 * anything else a text. A replacement is the list with the target exchanged for the content and
 * neighbouring texts joined.
 */
@Verifies("JAPI-314")
final class XmlReplacementTest {

  private static final List<String> TARGETS = List.of("old", "<old/>", "<!--old-->", "<?old x?>");
  private static final List<String> NEIGHBOURS = List.of("", "left", "<n/>", "<!--n-->");
  private static final List<String> COPIES = List.of("new", "<new/>", "<!--new-->", "<?new x?>");
  private static final List<List<String>> STREAMS =
      List.of(List.of("<new/>"), List.of("<!--new-->", "<new/>"), List.of("<?new x?>", "<!--c-->", "<new/>"),
          List.of("new", "<new/>"), List.of("new"), List.of("<!--new-->"), List.of());

  @TempDir
  Path directory;

  private Database<XmlResourceSession> database;

  @BeforeEach
  void setUp() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    database = Databases.openXmlDatabase(directory.resolve("db"));
  }

  @AfterEach
  void tearDown() {
    database.close();
  }

  /** Clauses 1, 2 and 5 for a copied node, in every neighbourhood below an element. */
  @ParameterizedTest
  @EnumSource(HashType.class)
  void aNodeIsReplacedByACopy(final HashType hashes) {
    try (final XmlResourceSession session = resource("target", hashes);
        final XmlResourceSession sources = resource("source", HashType.NONE)) {
      write(sources, COPIES);
      try (final XmlNodeReadOnlyTrx source = sources.beginNodeReadOnlyTrx()) {
        forEveryNeighbourhood(session, (writer, children, target) -> {
          for (final String content : COPIES) {
            moveToChild(source, COPIES.indexOf(content));
            final long sourceKey = source.getNodeKey();
            moveToChild(writer, target);
            assertSame(writer, writer.replaceNode(source));
            assertEquals(sourceKey, source.getNodeKey());
            assertReplaced(writer, children, target, List.of(content));
          }
        });
      }
    }
  }

  /** The same clauses for content whose first node, and whose number of nodes, varies. */
  @ParameterizedTest
  @EnumSource(HashType.class)
  void aNodeIsReplacedByTheNodesOfAReader(final HashType hashes) {
    try (final XmlResourceSession session = resource("target", hashes)) {
      forEveryNeighbourhood(session, (writer, children, target) -> {
        for (final List<String> content : STREAMS) {
          moveToChild(writer, target);
          assertSame(writer, writer.replaceNode(events(content)));
          assertReplaced(writer, children, target, content);
        }
      });
    }
  }

  /** Clause 5: the nodes beside the replaced one keep their identity. */
  @Test
  void theNeighboursStayTheSameNodes() {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING)) {
      write(session, List.of("left", "<!--old-->", "right"));
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final List<Long> before = childKeys(writer);
        moveToChild(writer, 1);
        writer.replaceNode(events(List.of("<new/>")));
        final long key = writer.getNodeKey();
        assertEquals(List.of(before.get(0), key, before.get(2)), childKeys(writer));
        writer.commit();
      }
    }
  }

  /** Clause 3: a refusal that is known beforehand changes nothing, and the transaction goes on. */
  @Test
  void aReplacementThatCannotBeStoredIsRefusedBeforeItChangesAnything() {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING);
        final XmlResourceSession sources = resource("source", HashType.NONE)) {
      write(sources, List.of("text", "<e/>"));
      try (final XmlNodeTrx writer = sources.beginNodeTrx()) {
        moveToRootElement(writer);
        writer.insertAttribute(new QNm("k"), "v");
        writer.commit();
      }
      write(session, List.of("<a/>"));
      try (final XmlNodeTrx writer = session.beginNodeTrx();
          final XmlNodeReadOnlyTrx source = sources.beginNodeReadOnlyTrx()) {
        writer.moveToFirstChild();
        writer.insertAttribute(new QNm("k"), "v");
        final long attribute = writer.getNodeKey();
        writer.moveToParent();
        final long root = writer.getNodeKey();
        writer.insertCommentAsLeftSibling("c");
        final long comment = writer.getNodeKey();

        moveToChild(source, 1);
        assertRefused(IllegalStateException.class, writer, comment, source);
        assertRefused(IllegalStateException.class, writer, attribute, source);
        assertRefused(SirixUsageException.class, writer, 0, source);
        moveToChild(source, 0);
        assertRefused(IllegalStateException.class, writer, comment, source);
        source.moveToDocumentRoot();
        assertRefused(UnsupportedOperationException.class, writer, root, source);
        moveToChild(source, 1);
        assertTrue(source.moveToParent());
        assertTrue(source.moveToAttribute(0));
        assertRefused(IllegalStateException.class, writer, root, source);
        writer.moveTo(attribute);
        assertThrows(IllegalArgumentException.class, () -> writer.replaceNode(events(List.of("<e/>"))));
        assertEquals(attribute, writer.getNodeKey());

        writer.commit();
        assertEquals(List.of("<!--c-->", "<r/>"), top(writer));
      }
    }
  }

  /**
   * Clause 3 for a text beside the root element, which an element must not replace: a copy is refused
   * before the text is removed, a reader when its element arrives, and neither loses the text.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aTextBesideTheRootElementIsNotReplacedByAnElement(final boolean before) {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("r"));
      if (before) {
        writer.insertTextAsLeftSibling("beside");
      } else {
        writer.insertTextAsRightSibling("beside");
      }
      final long text = writer.getNodeKey();
      writer.commit();
      final List<String> expected = before
          ? List.of("beside", "<r/>")
          : List.of("<r/>", "beside");
      try (final XmlNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx()) {
        moveToRootElement(source);
        assertRefused(IllegalStateException.class, writer, text, source);
        assertEquals(expected, top(writer));
        writer.commit();

        writer.moveTo(text);
        assertThrows(IllegalStateException.class, () -> writer.replaceNode(events(List.of("<new/>"))));
        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();
        assertEquals(expected, top(writer));
        assertTrue(writer.moveTo(text));
      }
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
  }

  /** Clauses 1 and 3: the stored node that is to take the place cannot be read. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  void aNodeWhoseReplacementCannotBeReadIsNotLost(final int target) {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING);
        final XmlResourceSession sources = resource("source", HashType.NONE)) {
      write(session, TARGETS);
      write(sources, List.of("<new/>"));
      final int revision = session.getMostRecentRevisionNumber();
      try (final XmlNodeTrx writer = session.beginNodeTrx();
          final XmlNodeReadOnlyTrx source = sources.beginNodeReadOnlyTrx()) {
        moveToChild(source, 0);
        final XmlNodeReadOnlyTrx reader = mock(XmlNodeReadOnlyTrx.class, delegatesTo(sources.beginNodeReadOnlyTrx()));
        final SirixIOException cause = new SirixIOException("the source cannot be read");
        doThrow(cause).when(reader).getName();
        final XmlResourceSession failing = mock(XmlResourceSession.class, delegatesTo(sources));
        doReturn(reader).when(failing).beginNodeReadOnlyTrx(anyInt());
        final XmlNodeReadOnlyTrx unreadable = mock(XmlNodeReadOnlyTrx.class, delegatesTo(source));
        doReturn(failing).when(unreadable).getResourceSession();

        moveToChild(writer, target);
        assertSame(cause, assertThrows(SirixIOException.class, () -> writer.replaceNode(unreadable)));
        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();
        assertEquals(TARGETS, children(writer));
      }
      assertEquals(revision, session.getMostRecentRevisionNumber());
    }
  }

  /** Clauses 3 and 4: content that breaks off commits nothing, automatically or explicitly. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  void aReplacementThatBreaksOffCommitsNothing(final int autoCommit) {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING)) {
      final List<String> children = List.of("left", "<old/>", "right");
      write(session, children);
      final int revision = session.getMostRecentRevisionNumber();
      final int target = 1;
      final XMLEventReader content = XmlShredder.createStringReader("<!--new--><new><a></new>");
      try (final XmlNodeTrx writer = autoCommit == 0
          ? session.beginNodeTrx()
          : session.beginNodeTrx(autoCommit)) {
        moveToChild(writer, target);
        assertThrows(RuntimeException.class, () -> writer.replaceNode(content));
        assertThrows(SirixUsageException.class, writer::commit);
        writer.moveToDocumentRoot();
        assertThrows(SirixUsageException.class, () -> writer.insertCommentAsFirstChild("c"));
        writer.rollback();
        assertEquals(children, children(writer));
      }
      assertEquals(revision, session.getMostRecentRevisionNumber());
    }
  }

  /** Clause 4: whichever modification is due for an automatic commit, no revision lacks a node. */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4, 5, 7})
  void everyAutomaticRevisionHoldsWholeReplacements(final int autoCommit) {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING)) {
      write(session, List.of("0", "<e/>", "x"));
      try (final XmlNodeTrx writer = session.beginNodeTrx(autoCommit)) {
        for (int i = 1; i <= 12; i++) {
          moveToChild(writer, 0);
          writer.replaceNode(events(List.of(Integer.toString(i))));
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.replaceNode(XmlShredder.createStringReader("<r>" + i + "<e/>x</r>"));
        }
        writer.commit();
      }
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(List.of("<r/>"), top(reader), "revision " + revision);
          final List<String> children = children(reader);
          assertEquals(List.of("<e/>", "x"), children.subList(1, 3), "revision " + revision);
          assertEquals(3, children.size());
        }
      }
    }
  }

  /**
   * Clause 3: an attribute or a namespace for an element is refused for its kind, also where the
   * parent of the element could not take its name either.
   */
  @Test
  void anAttributeOrANamespaceForAnElementIsRefusedForItsKind() {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          XmlShredder.createStringReader("<r xmlns:p=\"u\" k=\"v\"><a xmlns:p=\"w\" k=\"x\"/></r>"),
          XmlNodeTrx.Commit.No);
      writer.commit();
      try (final XmlNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx()) {
        moveToChild(writer, 0);
        final long element = writer.getNodeKey();
        moveToChild(source, 0);
        source.moveToAttribute(0);
        assertRefused(IllegalStateException.class, writer, element, source);
        source.moveToParent();
        source.moveToNamespace(0);
        assertRefused(IllegalStateException.class, writer, element, source);
      }
    }
  }

  /** Clauses 1 and 2 for a namespace declaration. */
  @Test
  void aNamespaceIsReplacedByACopy() {
    try (final XmlResourceSession session = resource("target", HashType.ROLLING);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r xmlns:p=\"u\"><a xmlns:q=\"w\"/></r>"),
          XmlNodeTrx.Commit.No);
      writer.commit();
      try (final XmlNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx()) {
        moveToChild(source, 0);
        source.moveToNamespace(0);
        moveToRootElement(writer);
        final long root = writer.getNodeKey();
        writer.moveToNamespace(0);

        assertSame(writer, writer.replaceNode(source));

        assertEquals(NodeKind.NAMESPACE, writer.getKind());
        assertEquals("q", writer.getName().getPrefix());
        assertEquals("w", writer.getName().getNamespaceURI());
        assertEquals(root, writer.getParentKey());
        writer.moveToParent();
        assertEquals(1, writer.getNamespaceCount());
        writer.commit();
      }
    }
  }

  private static void assertRefused(final Class<? extends RuntimeException> type, final XmlNodeTrx writer,
      final long target, final XmlNodeReadOnlyTrx source) {
    assertTrue(writer.moveTo(target));
    final long nodes = writer.getMaxNodeKey();
    assertThrows(type, () -> writer.replaceNode(source));
    assertEquals(target, writer.getNodeKey());
    assertEquals(nodes, writer.getMaxNodeKey());
  }

  private static void assertReplaced(final XmlNodeTrx writer, final List<String> children, final int target,
      final List<String> content) {
    final String context = children + " with " + content + " at " + target;
    final List<String> expected = new ArrayList<>();
    int first = -1;
    for (int i = 0; i < children.size(); i++) {
      if (i != target) {
        append(expected, children.get(i));
      } else {
        for (final String node : content) {
          append(expected, node);
          first = first < 0
              ? expected.size() - 1
              : first;
        }
      }
    }
    final long cursor = writer.getNodeKey();
    final List<Long> keys = childKeys(writer);
    if (first >= 0) {
      assertEquals(keys.get(first), cursor, context);
    } else if (keys.isEmpty()) {
      assertEquals(rootElementKey(writer), cursor, context);
    } else {
      // On the right neighbour, unless there is none or it joined the left one.
      assertEquals(keys.get(Math.min(target, keys.size() - 1)), cursor, context);
    }
    assertEquals(expected, children(writer), context);
    PathSummaryOracle.assertConsistent(writer, writer.getPathSummary(), true, context);
    XmlStoredDeweyIds.assertFollowDocument(writer, context);
    writer.rollback();
    assertEquals(children, children(writer), context);
  }

  private static void append(final List<String> nodes, final String node) {
    final int last = nodes.size() - 1;
    if (!node.startsWith("<") && last >= 0 && !nodes.get(last).startsWith("<")) {
      nodes.set(last, nodes.get(last) + node);
    } else {
      nodes.add(node);
    }
  }

  private interface Neighbourhood {
    void check(XmlNodeTrx writer, List<String> children, int target);
  }

  private static void forEveryNeighbourhood(final XmlResourceSession session, final Neighbourhood check) {
    for (final String target : TARGETS) {
      for (final String left : NEIGHBOURS) {
        for (final String right : NEIGHBOURS) {
          if (!target.startsWith("<") && ("left".equals(left) || "left".equals(right))) {
            continue;
          }
          final List<String> children = new ArrayList<>();
          if (!left.isEmpty()) {
            children.add(left);
          }
          final int place = children.size();
          children.add(target);
          if (!right.isEmpty()) {
            children.add(right.replace("left", "right"));
          }
          write(session, children);
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            check.check(writer, children, place);
          }
        }
      }
    }
  }

  private XmlResourceSession resource(final String name, final HashType hashes) {
    database.createResource(ResourceConfiguration.newBuilder(name)
                                                 .buildPathSummary(true)
                                                 .useDeweyIDs(true)
                                                 .storeDiffs(false)
                                                 .hashType(hashes)
                                                 .build());
    return database.beginResourceSession(name);
  }

  /** Makes the children of the root element the given ones. */
  private static void write(final XmlResourceSession session, final List<String> children) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      if (writer.moveToFirstChild()) {
        writer.remove();
      }
      writer.moveToDocumentRoot();
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r>" + String.join("", children) + "</r>"),
          XmlNodeTrx.Commit.No);
      writer.commit();
      assertEquals(children, children(writer));
    }
  }

  private static XMLEventReader events(final List<String> nodes) {
    final XMLEventFactory events = XMLEventFactory.newInstance();
    final Queue<XMLEvent> queue = new ArrayDeque<>();
    queue.add(events.createStartDocument());
    for (final String node : nodes) {
      if (node.startsWith("<!--")) {
        queue.add(events.createComment(node.substring(4, node.length() - 3)));
      } else if (node.startsWith("<?")) {
        queue.add(events.createProcessingInstruction(node.substring(2, node.indexOf(' ')),
            node.substring(node.indexOf(' ') + 1, node.length() - 2)));
      } else if (node.startsWith("<")) {
        final String name = node.substring(1, node.length() - 2);
        queue.add(events.createStartElement("", "", name));
        queue.add(events.createEndElement("", "", name));
      } else {
        queue.add(events.createCharacters(node));
      }
    }
    queue.add(events.createEndDocument());
    try {
      return XmlShredder.createQueueReader(queue);
    } catch (final IOException | XMLStreamException e) {
      throw new AssertionError(e);
    }
  }

  private static void moveToChild(final XmlNodeReadOnlyTrx rtx, final int index) {
    assertTrue(rtx.moveTo(childKeys(rtx).get(index)));
  }

  private static List<Long> childKeys(final XmlNodeReadOnlyTrx rtx) {
    final List<Long> keys = new ArrayList<>();
    moveToRootElement(rtx);
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      keys.add(rtx.getNodeKey());
    }
    return keys;
  }

  private static long rootElementKey(final XmlNodeReadOnlyTrx rtx) {
    moveToRootElement(rtx);
    return rtx.getNodeKey();
  }

  private static List<String> children(final XmlNodeReadOnlyTrx rtx) {
    moveToRootElement(rtx);
    return texts(rtx);
  }

  private static List<String> top(final XmlNodeReadOnlyTrx rtx) {
    rtx.moveToDocumentRoot();
    return texts(rtx);
  }

  private static void moveToRootElement(final XmlNodeReadOnlyTrx rtx) {
    rtx.moveToDocumentRoot();
    assertTrue(rtx.moveToFirstChild());
    while (rtx.getKind() != NodeKind.ELEMENT) {
      assertTrue(rtx.moveToRightSibling());
    }
  }

  private static List<String> texts(final XmlNodeReadOnlyTrx rtx) {
    final List<String> nodes = new ArrayList<>();
    long left = -1;
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      assertEquals(left, rtx.getLeftSiblingKey(), "the sibling chain is linked both ways");
      left = rtx.getNodeKey();
      nodes.add(switch (rtx.getKind()) {
        case ELEMENT -> "<" + rtx.getName().getLocalName() + "/>";
        case COMMENT -> "<!--" + rtx.getValue() + "-->";
        case PROCESSING_INSTRUCTION -> "<?" + rtx.getName().getLocalName() + " " + rtx.getValue() + "?>";
        default -> rtx.getValue();
      });
    }
    return nodes;
  }
}
