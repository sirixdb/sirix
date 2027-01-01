package io.sirix.service.xml.content;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.events.XMLEvent;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("JAPI-314")
@Verifies("JAPI-316")
@Verifies("JAPI-318")
final class XmlFragmentWhitespaceTest {
  private static final String SPACE = " \t\n ";

  @TempDir
  Path directory;

  enum Edit {
    FIRST, LEFT, RIGHT, REPLACE
  }

  record Case(Edit edit, boolean element, boolean split, boolean filtered) {
  }

  static Stream<Case> fragments() {
    return Stream.of(Edit.values())
                 .flatMap(
                     edit -> Stream.of(false, true)
                                   .flatMap(element -> Stream.of(false, true)
                                                             .flatMap(split -> Stream.of(false, true)
                                                                                     .map(filtered -> new Case(edit,
                                                                                         element, split, filtered)))));
  }

  static Stream<Case> documents() {
    return Stream.of(Edit.values()).map(edit -> new Case(edit, true, true, false));
  }

  @ParameterizedTest
  @MethodSource("fragments")
  void fragmentTextSurvivesReopeningAndJoinsItsNeighbours(final Case test) throws Exception {
    final String right = "right";
    final String before = switch (test.edit) {
      case FIRST -> "<r>" + right + "<anchor/></r>";
      case LEFT, REPLACE -> "<r>left<anchor/>" + right + "</r>";
      case RIGHT -> "<r><anchor/>" + right + "</r>";
    };
    final String content = (test.filtered
        ? ""
        : SPACE)
        + (test.element
            ? "<new/>"
            : "");
    final String after = switch (test.edit) {
      case FIRST -> "<r>" + content + right + "<anchor/></r>";
      case LEFT -> "<r>left" + content + "<anchor/>" + right + "</r>";
      case RIGHT -> "<r><anchor/>" + content + right + "</r>";
      case REPLACE -> "<r>left" + content + right + "</r>";
    };
    exercise(test, before, after, false, false);
  }

  @ParameterizedTest
  @MethodSource("fragments")
  void documentTargetsNeverStoreWhitespaceText(final Case test) throws Exception {
    final String before = "<!--anchor-->";
    final String content = test.element
        ? "<new/>"
        : "";
    final String after = switch (test.edit) {
      case FIRST, LEFT -> content + before;
      case RIGHT -> before + content;
      case REPLACE -> content;
    };
    exercise(test, before, after, true, false);
  }

  @ParameterizedTest
  @MethodSource("documents")
  void wholeDocumentReadersOmitOutsideWhitespaceEvenInsideAnElement(final Case test) throws Exception {
    final String before = "<r><anchor/></r>";
    final String content = "<new>" + SPACE + "</new>";
    final String after = switch (test.edit) {
      case FIRST, LEFT -> "<r>" + content + "<anchor/></r>";
      case RIGHT -> "<r><anchor/>" + content + "</r>";
      case REPLACE -> "<r>" + content + "</r>";
    };
    exercise(test, before, after, false, true);
  }

  private void exercise(final Case test, final String before, final String after, final boolean documentTarget,
      final boolean wholeDocument) throws Exception {
    final Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final long anchor;
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("document").build());
      try (final XmlResourceSession session = database.beginResourceSession("document");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        if (documentTarget) {
          writer.insertCommentAsFirstChild("anchor");
          writer.commit();
        } else {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(before));
        }
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        if (!documentTarget) {
          assertTrue(writer.moveToFirstChild());
          if (writer.isText()) {
            assertTrue(writer.moveToRightSibling());
          }
        }
        anchor = writer.getNodeKey();
        if (test.edit == Edit.FIRST) {
          assertTrue(writer.moveToParent());
        }
        final XMLEventReader reader = reader(test, wholeDocument);
        switch (test.edit) {
          case FIRST -> writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
          case LEFT -> writer.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
          case RIGHT -> writer.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
          case REPLACE -> writer.replaceNode(reader);
        }
        assertEquals(1, session.getMostRecentRevisionNumber());
        writer.commit();
        assertEquals(2, session.getMostRecentRevisionNumber());
      }
    }
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession("document")) {
      assertEquals(contentOf(before), XmlContent.of(session, 1));
      assertEquals(contentOf(after), XmlContent.of(session, 2));
      try (final XmlNodeReadOnlyTrx old = session.beginNodeReadOnlyTrx(1);
          final XmlNodeReadOnlyTrx current = session.beginNodeReadOnlyTrx(2)) {
        assertTrue(old.moveTo(anchor));
        if (test.edit == Edit.REPLACE) {
          assertFalse(current.moveTo(anchor));
        } else {
          assertTrue(current.moveTo(anchor));
        }
      }
    }
  }

  private static List<String> contentOf(final String fragment) {
    final List<String> items = XmlContent.of("<wrapper>" + fragment + "</wrapper>");
    return items.subList(1, items.size() - 1);
  }

  private static XMLEventReader reader(final Case test, final boolean wholeDocument) throws Exception {
    final XMLEventFactory factory = XMLEventFactory.newFactory();
    final Queue<XMLEvent> events = new ArrayDeque<>();
    if (wholeDocument) {
      events.add(factory.createStartDocument());
    }
    if (test.split) {
      events.add(factory.createCharacters(" \t"));
      events.add(factory.createCData("\n "));
    } else {
      events.add(factory.createCharacters(SPACE));
    }
    if (test.element) {
      events.add(factory.createStartElement("", "", "new"));
      if (wholeDocument) {
        events.add(factory.createCharacters(SPACE));
      }
      events.add(factory.createEndElement("", "", "new"));
    }
    if (wholeDocument) {
      events.add(factory.createCharacters(SPACE));
      events.add(factory.createEndDocument());
    }
    final XMLEventReader reader = XmlShredder.createQueueReader(events);
    return test.filtered
        ? XmlShredder.dropWhitespaceOnlyText(reader)
        : reader;
  }
}
