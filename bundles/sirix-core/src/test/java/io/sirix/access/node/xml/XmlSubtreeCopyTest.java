package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-303: a subtree copy equals its source node by node. The sources are written through the
 * update API.
 */
final class XmlSubtreeCopyTest {

  private static final String SOURCE = "source";

  private static final String OTHER = "other";

  private static final String URN_A = "urn:a";

  /** Where the copy is inserted, relative to the element {@code anchor}. */
  private enum Position {
    FIRST_CHILD {
      @Override
      void copy(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source) {
        writer.copySubtreeAsFirstChild(source);
      }
    },
    LEFT_SIBLING {
      @Override
      void copy(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source) {
        writer.copySubtreeAsLeftSibling(source);
      }
    },
    RIGHT_SIBLING {
      @Override
      void copy(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source) {
        writer.copySubtreeAsRightSibling(source);
      }
    };

    abstract void copy(XmlNodeTrx writer, XmlNodeReadOnlyTrx source);
  }

  @TempDir
  Path directory;

  private Database<XmlResourceSession> database;

  @BeforeEach
  void openDatabase() {
    final Path path = directory.resolve("copies");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    database = Databases.openXmlDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(SOURCE).build());
    database.createResource(ResourceConfiguration.newBuilder(OTHER).build());
  }

  @AfterEach
  void closeDatabase() {
    database.close();
  }

  private static Stream<Arguments> copies() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final Position position : Position.values()) {
      for (final String target : List.of(SOURCE, OTHER)) {
        for (final boolean olderRevision : new boolean[] {false, true}) {
          arguments.add(Arguments.of(position, target, olderRevision));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest
  @MethodSource("copies")
  void copyEqualsItsSourceNodeByNode(final Position position, final String target, final boolean olderRevision) {
    try (final XmlResourceSession source = database.beginResourceSession(SOURCE)) {
      final long recordKey = writeRecord(source);
      final int revision = source.getMostRecentRevisionNumber();
      final List<String> expected = describeRevision(source, revision, recordKey);
      if (olderRevision) {
        changeRecord(source, recordKey);
        assertNotEquals(expected, describeRevision(source, source.getMostRecentRevisionNumber(), recordKey));
      }

      // A second session of the same resource is the same object, and the database closes the rest.
      final XmlResourceSession destination = database.beginResourceSession(target);
      final long anchorKey = target.equals(SOURCE)
          ? anchorOf(source)
          : writeAnchor(destination);
      final long copyKey;
      try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(revision);
          final XmlNodeTrx writer = destination.beginNodeTrx()) {
        assertTrue(reader.moveTo(recordKey));
        assertTrue(writer.moveTo(anchorKey));
        position.copy(writer, reader);
        copyKey = writer.getNodeKey();
        assertEquals(recordKey, reader.getNodeKey(), "the copy must not move the caller's source cursor");
        assertPosition(writer, position, copyKey, anchorKey);
        assertEquals(expected, describe(writer, copyKey), "before the commit");
        writer.commit();
      }
      assertEquals(expected, describeRevision(destination, destination.getMostRecentRevisionNumber(), copyKey),
          "after the commit");
      assertEquals(expected, describeRevision(source, revision, recordKey), "the source must be unchanged");
    }
  }

  /** The roots that are no elements: a text, a comment and a processing instruction. */
  @ParameterizedTest
  @EnumSource(Position.class)
  void copyOfASingleNodeKeepsItsValue(final Position position) {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE)) {
      final List<Long> keys = new ArrayList<>();
      final long anchorKey;
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        writer.insertElementAsFirstChild(new QNm("singles"));
        keys.add(writer.insertTextAsFirstChild(" \t text \n").getNodeKey());
        keys.add(writer.insertCommentAsRightSibling("  comment ").getNodeKey());
        keys.add(writer.insertPIAsRightSibling("target", " data  ").getNodeKey());
        keys.add(writer.insertCommentAsRightSibling("").getNodeKey());
        writer.moveToParent();
        anchorKey = writer.insertElementAsRightSibling(new QNm("anchor")).getNodeKey();
        writer.commit();
      }
      for (final long key : keys) {
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1);
            final XmlNodeTrx writer = session.beginNodeTrx()) {
          final List<String> expected = describe(reader, key);
          assertTrue(writer.moveTo(anchorKey));
          position.copy(writer, reader);
          assertEquals(expected, describe(writer, writer.getNodeKey()));
          assertPosition(writer, position, writer.getNodeKey(), anchorKey);
          writer.rollback();
        }
      }
    }
  }

  /** Texts of the copy never merge with each other; a text at its edge stays inside the copy. */
  @Test
  void copyBetweenTextsLeavesTheNeighboursAlone() {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("root"));
      final long before = writer.insertTextAsFirstChild(" before ").getNodeKey();
      final long record = writer.insertElementAsRightSibling(new QNm("record")).getNodeKey();
      writer.insertTextAsFirstChild("  ");
      writer.insertElementAsRightSibling(new QNm("part"));
      writer.insertTextAsRightSibling(" \n ");
      writer.moveTo(record);
      final long after = writer.insertTextAsRightSibling(" after ").getNodeKey();
      writer.commit();

      final long copy;
      final List<String> expected;
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        expected = describe(reader, record);
        assertTrue(writer.moveTo(before));
        copy = writer.copySubtreeAsRightSibling(reader).getNodeKey();
      }
      assertEquals(expected, describe(writer, copy));
      assertEquals(before, writer.getLeftSiblingKey());
      assertEquals(record, writer.getRightSiblingKey());
      assertTrue(writer.moveTo(before));
      assertEquals(" before ", writer.getValue());
      assertTrue(writer.moveTo(after));
      assertEquals(" after ", writer.getValue());
      writer.rollback();
    }
  }

  /** A replacement by a node of a transaction is a copy, too. */
  @Test
  void replacementByANodeIsExact() {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE)) {
      final long recordKey = writeRecord(session);
      final long anchorKey = anchorOf(session);
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        final List<String> expected = describe(reader, recordKey);
        assertTrue(writer.moveTo(anchorKey));
        writer.replaceNode(reader);
        assertEquals(expected, describe(writer, writer.getNodeKey()));
        assertFalse(writer.moveTo(anchorKey), "the replaced node is gone");
        writer.rollback();
      }
    }
  }

  /** A document node stands for its children; here it has one. */
  @Test
  void copyOfADocumentNodeCopiesTheNodeBelowIt() {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE);
        final XmlResourceSession other = database.beginResourceSession(OTHER)) {
      writeRecord(session);
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = other.beginNodeTrx()) {
        assertTrue(reader.moveToDocumentRoot());
        writer.copySubtreeAsFirstChild(reader);
        final long copy = writer.getNodeKey();
        assertTrue(reader.moveToFirstChild());
        assertEquals(describe(reader, reader.getNodeKey()), describe(writer, copy));
        assertEquals(0L, writer.getParentKey());
        writer.rollback();
      }
    }
  }

  /** Comments and processing instructions around the root element belong to the document too. */
  @ParameterizedTest
  @EnumSource(Position.class)
  void copyOfADocumentNodeCopiesEveryNodeBelowIt(final Position position) {
    try (final XmlResourceSession source = database.beginResourceSession(SOURCE);
        final XmlResourceSession other = database.beginResourceSession(OTHER)) {
      try (final XmlNodeTrx writer = source.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<!--a--><?b c?><r> <s/> </r><!--d--><?e?>"));
      }
      try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = other.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<root><v/><anchor><w/></anchor><x/></root>"),
            XmlNodeTrx.Commit.No);
        writer.moveToFirstChild();
        writer.moveToRightSibling();
        assertEquals("anchor", writer.getName().getLocalName());
        position.copy(writer, reader);
        final long cursor = writer.getNodeKey();
        writer.moveToDocumentRoot();
        final String copy = "<!--a--><?b c?><r> <s/> </r><!--d--><?e?>";
        final String expected = switch (position) {
          case FIRST_CHILD -> "<root><v/><anchor>" + copy + "<w/></anchor><x/></root>";
          case LEFT_SIBLING -> "<root><v/>" + copy + "<anchor><w/></anchor><x/></root>";
          case RIGHT_SIBLING -> "<root><v/><anchor><w/></anchor>" + copy + "<x/></root>";
        };
        assertEquals(XmlContent.of(expected), XmlContent.childrenOf(writer));
        writer.moveTo(cursor);
        assertEquals(position == Position.LEFT_SIBLING
            ? NodeKind.PROCESSING_INSTRUCTION
            : NodeKind.COMMENT, writer.getKind(), "the cursor stands on the item next to the anchor");
        writer.rollback();
      }
    }
  }

  /**
   * An element behind a comment is refused beside the root as one that comes first, before anything
   * is written.
   */
  @ParameterizedTest
  @CsvSource({"LEFT_SIBLING,<!--a--><r/><!--b-->", "RIGHT_SIBLING,<!--a--><r/><!--b-->", "LEFT_SIBLING,<!--a--><r/>",
      "RIGHT_SIBLING,<!--a--><r/>"})
  void aWholeDocumentIsNotCopiedBesideTheRootElement(final Position position, final String copied) {
    try (final XmlResourceSession source = database.beginResourceSession(SOURCE);
        final XmlResourceSession other = database.beginResourceSession(OTHER)) {
      try (final XmlNodeTrx writer = source.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(copied));
      }
      try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = other.beginNodeTrx()) {
        final long root = writer.insertElementAsFirstChild(new QNm("root")).getNodeKey();
        final List<String> document = describe(writer, 0L);
        writer.moveTo(root);
        assertThrows(IllegalStateException.class, () -> position.copy(writer, reader));
        assertEquals(document, describe(writer, 0L), "a refused copy inserts nothing");
        writer.moveTo(root);
        reader.moveToFirstChild();
        position.copy(writer, reader);
        assertEquals("a", writer.getValue(), "the comment alone may stand beside the root");
        writer.rollback();
      }
    }
  }

  /** A document without a root element holds nothing that is refused there. */
  @ParameterizedTest
  @CsvSource({"LEFT_SIBLING,a|b|root", "RIGHT_SIBLING,root|a|b"})
  void aDocumentOfCommentsIsCopiedBesideTheRootElement(final Position position, final String expected) {
    try (final XmlResourceSession source = database.beginResourceSession(SOURCE);
        final XmlResourceSession other = database.beginResourceSession(OTHER)) {
      try (final XmlNodeTrx writer = source.beginNodeTrx()) {
        writer.insertCommentAsFirstChild("a").insertCommentAsRightSibling("b").commit();
      }
      try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = other.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        position.copy(writer, reader);
        writer.moveToDocumentRoot();
        final List<String> children = new ArrayList<>();
        for (boolean found = writer.moveToFirstChild(); found; found = writer.moveToRightSibling()) {
          children.add(writer.isElement()
              ? writer.getName().getLocalName()
              : writer.getValue());
        }
        assertEquals(expected, String.join("|", children));
        writer.rollback();
      }
    }
  }

  @Test
  void copyOfAnEmptyDocumentInsertsNothing() {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE);
        final XmlResourceSession other = database.beginResourceSession(OTHER);
        final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = other.beginNodeTrx()) {
      writer.copySubtreeAsFirstChild(reader);
      assertEquals(0L, writer.getNodeKey());
      assertFalse(writer.hasFirstChild());
      writer.rollback();
    }
  }

  /**
   * The same empty source, into a destination that already has children: nothing is inserted, and the
   * cursor stands on the node that was already at the insert position, or on the anchor when there is
   * none.
   */
  @ParameterizedTest
  @EnumSource(Position.class)
  void copyOfAnEmptyDocumentLeavesADestinationWithChildrenAlone(final Position position) {
    try (final XmlResourceSession source = database.beginResourceSession(SOURCE);
        final XmlResourceSession other = database.beginResourceSession(OTHER)) {
      final long anchorKey;
      final long lonelyKey;
      try (final XmlNodeTrx writer = other.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        writer.insertElementAsFirstChild(new QNm("before"));
        anchorKey = writer.insertElementAsRightSibling(new QNm("anchor")).getNodeKey();
        writer.insertElementAsFirstChild(new QNm("existing"));
        lonelyKey = writer.insertElementAsFirstChild(new QNm("lonely")).getNodeKey();
        writer.moveTo(anchorKey);
        writer.insertElementAsRightSibling(new QNm("after"));
        writer.commit();
      }
      try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = other.beginNodeTrx()) {
        assertEquals(NodeKind.XML_DOCUMENT, reader.getKind());
        assertFalse(reader.hasFirstChild(), "the source document is empty");
        final List<String> document = describe(writer, 0L);

        assertTrue(writer.moveTo(anchorKey));
        position.copy(writer, reader);
        assertEquals(switch (position) {
          case FIRST_CHILD -> "existing";
          case LEFT_SIBLING -> "before";
          case RIGHT_SIBLING -> "after";
        }, writer.getName().getLocalName(), "the cursor stands on the node that was already there");
        assertEquals(document, describe(writer, 0L), "the copy inserted nothing");

        // The anchor has no first child, no left sibling and no right sibling.
        assertTrue(writer.moveTo(lonelyKey));
        position.copy(writer, reader);
        assertEquals(lonelyKey, writer.getNodeKey(), "the cursor stays on the anchor");
        assertEquals(document, describe(writer, 0L), "the copy inserted nothing");
        writer.rollback();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = Position.class, names = {"LEFT_SIBLING", "RIGHT_SIBLING"})
  void anElementIsNotCopiedBesideTheRootElementOrTheDocument(final Position position) {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE)) {
      final long recordKey = writeRecord(session);
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(reader.moveTo(recordKey));
        final List<String> document = describe(writer, 0L);
        assertThrows(IllegalStateException.class, () -> position.copy(writer, reader), "beside the document node");
        assertTrue(writer.moveToFirstChild());
        assertThrows(IllegalStateException.class, () -> position.copy(writer, reader), "beside the root element");
        assertEquals(document, describe(writer, 0L), "a refused copy inserts nothing");
        writer.rollback();
      }
    }
  }

  /**
   * An attribute or a namespace is no subtree root. The refused copy inserts nothing and leaves the
   * source's session with the transactions and storage readers it had, however often it is refused;
   * an accepted copy does the same.
   */
  @ParameterizedTest
  @EnumSource(Position.class)
  @Verifies("JAPI-303")
  void aCopyLeavesTheSourceSessionsReadersAsItFoundThem(final Position position) {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE)) {
      final long recordKey = writeRecord(session);
      final long anchorKey = anchorOf(session);
      final AbstractResourceSession<?, ?> sessionState = (AbstractResourceSession<?, ?>) session;
      try (final XmlNodeReadOnlyTrx attribute = session.beginNodeReadOnlyTrx();
          final XmlNodeReadOnlyTrx namespace = session.beginNodeReadOnlyTrx();
          final XmlNodeReadOnlyTrx element = session.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(attribute.moveTo(recordKey) && attribute.moveToAttribute(0));
        assertTrue(namespace.moveTo(recordKey) && namespace.moveToNamespace(0));
        assertTrue(element.moveTo(recordKey));
        assertTrue(writer.moveTo(anchorKey));
        final List<String> document = describe(writer, 0L);
        final int transactions = session.activeTrxCount();
        final int storageReaders = sessionState.activeStorageEngineReaderCount();

        for (int call = 0; call < 3; call++) {
          assertThrows(IllegalStateException.class, () -> position.copy(writer, attribute), "attribute source");
          assertThrows(IllegalStateException.class, () -> position.copy(writer, namespace), "namespace source");
        }
        assertEquals(document, describe(writer, 0L), "a refused copy inserts nothing");
        assertEquals(transactions, session.activeTrxCount(), "open node transactions after refused copies");
        assertEquals(storageReaders, sessionState.activeStorageEngineReaderCount(),
            "open storage readers after refused copies");
        assertTrue(attribute.isAttribute() && namespace.isNamespace(), "the sources' cursors stay where they were");

        assertTrue(writer.moveTo(anchorKey));
        position.copy(writer, element);
        assertEquals(transactions, session.activeTrxCount(), "open node transactions after a copy");
        assertEquals(storageReaders, sessionState.activeStorageEngineReaderCount(),
            "open storage readers after a copy");
        writer.rollback();
      }
    }
  }

  /** The walk keeps no frame per level, so a deep subtree does not exhaust the stack. */
  @Test
  void aDeepSubtreeIsCopied() {
    final int depth = 10_000;
    final String deep = "deep";
    database.createResource(
        ResourceConfiguration.newBuilder(deep).buildPathSummary(false).hashType(HashType.NONE).build());
    try (final XmlResourceSession session = database.beginResourceSession(deep);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("root"));
      final long source = writer.insertElementAsFirstChild(new QNm("level")).getNodeKey();
      for (int i = 1; i < depth; i++) {
        writer.insertElementAsFirstChild(new QNm("level"));
      }
      writer.insertTextAsFirstChild(" bottom ");
      writer.commit();
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertTrue(reader.moveTo(source));
        assertTrue(writer.moveTo(source));
        writer.copySubtreeAsRightSibling(reader);
      }
      int levels = 1;
      while (writer.moveToFirstChild()) {
        levels++;
      }
      assertEquals(depth + 1, levels);
      assertEquals(" bottom ", writer.getValue());
      writer.rollback();
    }
  }

  /** A load keeps the white space as a copy does (JAPI-318). */
  @Test
  void aLoadKeepsTheWhiteSpaceToo() {
    try (final XmlResourceSession session = database.beginResourceSession(SOURCE);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<a>  x  <b>   </b><!----></a>"),
          XmlNodeTrx.Commit.No);
      final long root = writer.getNodeKey();
      assertEquals(List.of("0 ELEMENT :a{} children=3 descendants=4", "1 TEXT [  x  ] children=0 descendants=0",
          "1 ELEMENT :b{} children=1 descendants=1", "2 TEXT [   ] children=0 descendants=0",
          "1 COMMENT [] children=0 descendants=0"), describe(writer, root));
      writer.rollback();
    }
  }

  /**
   * Writes {@code <root><p:record .../><anchor/></root>}. The record holds every kind of node and
   * every place where white space, a name or an order can get lost.
   *
   * @return the key of the record
   */
  private static long writeRecord(final XmlResourceSession session) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("root"));
      final long record = writer.insertElementAsFirstChild(new QNm(URN_A, "p", "record")).getNodeKey();
      // Two prefixes for one namespace, and a default namespace.
      writer.insertNamespace(new QNm(URN_A, "p", ""), Movement.TOPARENT);
      writer.insertNamespace(new QNm(URN_A, "q", ""), Movement.TOPARENT);
      writer.insertNamespace(new QNm("urn:default", "", ""), Movement.TOPARENT);
      // Neither in alphabetical nor in hash order.
      for (final String name : List.of("zeta", "alpha", "mid", "beta", "omega", "gamma", "delta", "eta")) {
        writer.insertAttribute(new QNm(name), "  " + name + "  ", Movement.TOPARENT);
      }
      writer.insertAttribute(new QNm(URN_A, "q", "alpha"), " \t\n ", Movement.TOPARENT);
      writer.insertAttribute(new QNm("empty"), "", Movement.TOPARENT);
      writer.insertAttribute(new QNm("escaped"), "\"<&>' &amp; \u00a0", Movement.TOPARENT);

      writer.insertTextAsFirstChild("  lead & <x> trail  ");
      writer.insertElementAsRightSibling(new QNm("b"));
      writer.insertTextAsRightSibling("   ");
      writer.insertElementAsRightSibling(new QNm("urn:b", "p", "same-prefix"));
      final long inner = writer.getNodeKey();
      writer.insertNamespace(new QNm("urn:b", "p", ""), Movement.TOPARENT);
      writer.insertAttribute(new QNm("urn:b", "p", "attribute"), " v ", Movement.TOPARENT);
      writer.insertTextAsFirstChild("\n\t");
      writer.insertCommentAsRightSibling("  a comment  ");
      writer.insertTextAsRightSibling(" between  words ");
      writer.insertCommentAsRightSibling("");
      writer.insertPIAsRightSibling("target", " some  data ");
      writer.insertPIAsRightSibling("bare", "");
      writer.insertElementAsRightSibling(new QNm(URN_A, "q", "other-prefix"));
      writer.insertTextAsFirstChild(" ]]> &amp; \r\n ");
      writer.moveToParent();
      writer.insertTextAsRightSibling(" ");
      writer.moveTo(inner);
      final long cdata = writer.insertElementAsRightSibling(new QNm("cdata")).getNodeKey();
      writer.insertSubtreeAsFirstChild(
          XmlShredder.createStringReader("<c>one <![CDATA[ <raw> & ]]> two<d/> <![CDATA[ ]]>x</c>"),
          XmlNodeTrx.Commit.No);
      writer.moveTo(cdata);
      writer.insertTextAsRightSibling("tail\n");
      writer.moveTo(record);
      writer.insertElementAsRightSibling(new QNm("anchor"));
      writer.insertElementAsFirstChild(new QNm("existing"));
      writer.commit();
      return record;
    }
  }

  /**
   * Makes the head differ from the first revision: a changed text, attribute and name, and a removal.
   */
  private static void changeRecord(final XmlResourceSession session, final long recordKey) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(writer.moveTo(recordKey));
      // The history edit keeps the prefix binding declared by writeRecord.
      writer.setName(new QNm(URN_A, "p", "renamed"));
      assertTrue(writer.moveToAttribute(0));
      writer.setValue("changed");
      assertTrue(writer.moveToParent());
      assertTrue(writer.moveToFirstChild());
      writer.setValue("changed");
      assertTrue(writer.moveToRightSibling());
      writer.remove();
      writer.commit();
    }
  }

  private static long writeAnchor(final XmlResourceSession session) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("root"));
      final long anchor = writer.insertElementAsFirstChild(new QNm("anchor")).getNodeKey();
      writer.insertElementAsFirstChild(new QNm("existing"));
      writer.commit();
      return anchor;
    }
  }

  private static long anchorOf(final XmlResourceSession session) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertTrue(reader.moveToDocumentRoot());
      assertTrue(reader.moveToFirstChild());
      assertTrue(reader.moveToFirstChild());
      assertTrue(reader.moveToRightSibling());
      assertEquals("anchor", reader.getName().getLocalName());
      return reader.getNodeKey();
    }
  }

  private static List<String> describeRevision(final XmlResourceSession session, final int revision, final long key) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return describe(reader, key);
    }
  }

  private static void assertPosition(final XmlNodeTrx writer, final Position position, final long copyKey,
      final long anchorKey) {
    assertTrue(writer.moveTo(anchorKey));
    assertEquals(NodeKind.ELEMENT, writer.getKind());
    assertEquals(copyKey, switch (position) {
      case FIRST_CHILD -> writer.getFirstChildKey();
      case LEFT_SIBLING -> writer.getLeftSiblingKey();
      case RIGHT_SIBLING -> writer.getRightSiblingKey();
    });
    assertTrue(writer.moveTo(copyKey));
  }
}
