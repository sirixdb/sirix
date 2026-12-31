/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.xml.shredder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** An import stores every node its reader still has, wherever the reader and the writer stand. */
final class XmlImportPositionTest {
  @TempDir
  Path directory;

  private interface Body {
    void run(XmlResourceSession session, XmlNodeTrx writer) throws XMLStreamException;
  }

  private void with(final String document, final int limit, final Body body) throws XMLStreamException {
    final Path path = directory.resolve("position");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data")) {
        if (!document.isEmpty()) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
            writer.commit();
          }
        }
        try (final XmlNodeTrx writer = limit == 0
            ? session.beginNodeTrx()
            : session.beginNodeTrx(limit)) {
          body.run(session, writer);
          writer.rollback();
        }
      }
    }
  }

  /** The children of the node the cursor stands on, by name, or by value where there is no name. */
  private static String children(final XmlNodeReadOnlyTrx cursor) {
    final StringBuilder children = new StringBuilder();
    final long parent = cursor.getNodeKey();
    if (cursor.moveToFirstChild()) {
      do {
        children.append(cursor.getKind() == NodeKind.ELEMENT
            ? cursor.getName().getLocalName()
            : cursor.getValue()).append(' ');
      } while (cursor.moveToRightSibling());
    }
    cursor.moveTo(parent);
    return children.toString();
  }

  private static void insert(final XmlNodeTrx writer, final InsertPosition position, final XMLEventReader reader) {
    switch (position) {
      case AS_FIRST_CHILD -> writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
      case AS_LEFT_SIBLING -> writer.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
      case AS_RIGHT_SIBLING -> writer.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
      default -> throw new AssertionError(position);
    }
  }

  private static void goToMiddle(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
    assertTrue(writer.moveToFirstChild());
    while (writer.getKind() != NodeKind.ELEMENT || !writer.getName().equals(new QNm("m"))) {
      assertTrue(writer.moveToRightSibling());
    }
  }

  @ParameterizedTest
  @EnumSource(value = InsertPosition.class, names = {"AS_FIRST_CHILD", "AS_LEFT_SIBLING", "AS_RIGHT_SIBLING"})
  @Verifies("TXN-921")
  void aReaderOnTheElementLosesNothing(final InsertPosition position) throws XMLStreamException {
    with("<r><l/><m/><n/></r>", 0, (session, writer) -> {
      goToMiddle(writer);
      final XMLEventReader reader = XmlShredder.createStringReader("<x><y/></x>");
      assertTrue(reader.nextEvent().isStartDocument());
      insert(writer, position, reader);
      assertEquals(new QNm("x"), writer.getName());
      assertEquals("y ", children(writer));
      writer.moveToParent();
      assertEquals(switch (position) {
        case AS_FIRST_CHILD -> "x ";
        case AS_LEFT_SIBLING -> "l x m n ";
        default -> "l m x n ";
      }, children(writer));
    });
  }

  @ParameterizedTest
  @EnumSource(value = InsertPosition.class, names = {"AS_FIRST_CHILD", "AS_LEFT_SIBLING", "AS_RIGHT_SIBLING"})
  @Verifies("TXN-921")
  void aReaderOnACommentImportsTheComment(final InsertPosition position) throws XMLStreamException {
    with("<r><l/><m/><n/></r>", 0, (session, writer) -> {
      goToMiddle(writer);
      final XMLEventReader reader = XmlShredder.createStringReader("<!--c--><x/>");
      assertTrue(reader.nextEvent().isStartDocument());
      insert(writer, position, reader);
      goToMiddle(writer);
      if (position != InsertPosition.AS_FIRST_CHILD) {
        writer.moveToParent();
      }
      assertEquals(switch (position) {
        case AS_FIRST_CHILD -> "c x ";
        case AS_LEFT_SIBLING -> "l c x m n ";
        default -> "l m c x n ";
      }, children(writer));
    });
  }

  @ParameterizedTest
  @EnumSource(value = InsertPosition.class, names = {"AS_FIRST_CHILD", "AS_LEFT_SIBLING", "AS_RIGHT_SIBLING"})
  @Verifies("JAPI-303")
  void recordsBeforeTheRootElementStandWhereTheImportWasAskedFor(final InsertPosition position)
      throws XMLStreamException {
    with("<r><l/><m><o/></m><n/></r>", 0, (session, writer) -> {
      goToMiddle(writer);
      insert(writer, position, XmlShredder.createStringReader("<!--c--><?i j?><x><y/></x>"));
      assertEquals(new QNm("x"), writer.getName());
      goToMiddle(writer);
      assertEquals(position == InsertPosition.AS_FIRST_CHILD
          ? "c j x o "
          : "o ", children(writer));
      writer.moveToParent();
      assertEquals(switch (position) {
        case AS_FIRST_CHILD -> "l m n ";
        case AS_LEFT_SIBLING -> "l c j x m n ";
        default -> "l m c j x n ";
      }, children(writer));
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"<r><m/><n/></r>", "<r><l/><m/><n/></r>"})
  @Verifies("JAPI-303")
  void aReplacementKeepsTheRecordsBeforeItsRootInPlace(final String document) throws XMLStreamException {
    with(document, 0, (session, writer) -> {
      goToMiddle(writer);
      writer.replaceNode(XmlShredder.createStringReader("<!--c--><?i j?><x><y/></x>"));
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      assertEquals((document.contains("<l/>")
          ? "l "
          : "") + "c j x n ", children(writer));
    });
  }

  @Test
  @Verifies("TXN-921")
  void aDocumentImportEndsOnItsRootElement() throws XMLStreamException {
    with("", 0, (session, writer) -> {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<!--c--><?i j?><x><y/></x>"),
          XmlNodeTrx.Commit.No);
      assertEquals(new QNm("x"), writer.getName());
      writer.moveToDocumentRoot();
      assertEquals("c j x ", children(writer));
    });
  }

  @Test
  @Verifies("TXN-309")
  void aFailedImportKeepsTheChangesThatWereDueBeforeIt() throws XMLStreamException {
    with("<r a='1'><m/></r>", 1, (session, writer) -> {
      writer.moveToFirstChild();
      writer.moveToAttribute(0);
      writer.setValue("due");
      writer.moveToParent();
      final int revision = session.getMostRecentRevisionNumber();
      assertThrows(RuntimeException.class,
          () -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<"), XmlNodeTrx.Commit.No));
      assertEquals(revision + 1, session.getMostRecentRevisionNumber());
      writer.rollback();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToAttribute(0);
      assertEquals("due", writer.getValue());
    });
  }

  @Test
  @Verifies("TXN-309")
  void aWriterPublishesAgainAfterARemovalThatMergedTexts() throws XMLStreamException {
    with("<r a='1'>x<m/>y</r>", 1, (session, writer) -> {
      goToMiddle(writer);
      writer.remove();
      final int revision = session.getMostRecentRevisionNumber();
      for (int i = 0; i < 3; i++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        assertEquals("xy ", children(writer));
        writer.moveToAttribute(0);
        writer.setValue("v" + i);
      }
      assertEquals(revision + 3, session.getMostRecentRevisionNumber());
    });
  }
}
