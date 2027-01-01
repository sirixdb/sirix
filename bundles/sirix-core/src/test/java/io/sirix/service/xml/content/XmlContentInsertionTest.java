package io.sirix.service.xml.content;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountSubprocess;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexType;
import io.sirix.node.xml.TextNode;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.CsvSource;

import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.XMLEvent;
import javax.xml.stream.util.EventReaderDelegate;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Verifies("JAPI-315")
final class XmlContentInsertionTest {
  @TempDir
  Path directory;

  record Case(InsertPosition position, String left, String right, String content) {
  }

  static Stream<Case> cases() {
    return Stream.of(InsertPosition.AS_FIRST_CHILD, InsertPosition.AS_LEFT_SIBLING, InsertPosition.AS_RIGHT_SIBLING)
                 .flatMap(
                     position -> Stream.of("left", "<l/>")
                                       .flatMap(left -> Stream.of("right", "<z/>")
                                                              .flatMap(right -> Stream.of(" x<new/>",
                                                                  "<new><one/>x<two/></new>",
                                                                  "<new><one/>x<two/>tail</new>", " x ")
                                                                                      .map(content -> new Case(position,
                                                                                          left, right, content)))));
  }

  @ParameterizedTest
  @MethodSource("cases")
  void insertionPreservesOrderAndHistory(final Case test) throws Exception {
    final String before = test.position == InsertPosition.AS_FIRST_CHILD
        ? "<r>" + test.right + "</r>"
        : "<r>" + test.left + "<a/>" + test.right + "</r>";
    final String after = switch (test.position) {
      case AS_FIRST_CHILD -> "<r>" + test.content + test.right + "</r>";
      case AS_LEFT_SIBLING -> "<r>" + test.left + test.content + "<a/>" + test.right + "</r>";
      case AS_RIGHT_SIBLING -> "<r>" + test.left + "<a/>" + test.content + test.right + "</r>";
      default -> throw new AssertionError();
    };
    final Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    long anchor = -1;
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(before));
        }
        try (final var writer = session.beginNodeTrx()) {
          writer.moveToFirstChild();
          if (test.position != InsertPosition.AS_FIRST_CHILD) {
            writer.moveToFirstChild();
            writer.moveToRightSibling();
            anchor = writer.getNodeKey();
          }
          insert(writer, test.position, fragment(test.content));
          assertEquals(1, session.getMostRecentRevisionNumber());
          writer.commit();
        }
      }
    }
    try (final var database = Databases.openXmlDatabase(path); final var session = database.beginResourceSession("r")) {
      assertEquals(XmlContent.of(before), XmlContent.of(session, 1));
      assertEquals(XmlContent.of(after), XmlContent.of(session, 2));
      if (anchor != -1) {
        try (final var reader = session.beginNodeReadOnlyTrx()) {
          assertTrue(reader.moveTo(anchor));
          assertEquals("a", reader.getName().getLocalName());
        }
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"KEEP_OPEN,empty", "KEEP_OPEN,element", "KEEP_OPEN,end", "KEEP_OPEN,text", "KEEP_OPEN_ASYNC_COMMIT,empty",
      "KEEP_OPEN_ASYNC_COMMIT,element", "KEEP_OPEN_ASYNC_COMMIT,end", "KEEP_OPEN_ASYNC_COMMIT,text"})
  void onlyAFollowingTextHoldsBackAutomaticRevisions(final AfterCommitState state, final String target)
      throws Exception {
    final Path path = directory.resolve("cadence");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r")) {
        if (!target.equals("empty")) {
          try (final var writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(target.equals("text")
                ? "<r>right</r>"
                : "<r><old/></r>"));
          }
        }
        final int before = session.getMostRecentRevisionNumber();
        try (final var writer = session.beginNodeTrx(100, state)) {
          writer.moveToDocumentRoot();
          if (!target.equals("empty")) {
            writer.moveToFirstChild();
          }
          final String tree = "<new>" + "<a>x</a>".repeat(1_000) + "</new>";
          if (target.equals("end")) {
            writer.moveToFirstChild();
            writer.insertSubtreeAsRightSibling(XmlShredder.createStringReader(tree), XmlNodeTrx.Commit.No);
          } else {
            writer.insertSubtreeAsFirstChild(target.equals("text")
                ? fragment("lead" + tree)
                : XmlShredder.createStringReader(tree), XmlNodeTrx.Commit.No);
          }
          if (target.equals("text")) {
            assertEquals(before, session.getMostRecentRevisionNumber());
          } else {
            assertTrue(session.getMostRecentRevisionNumber() > before + 1,
                "unprotected content retains intermediate commits");
          }
          writer.commit();
        }
      }
    }
  }

  static void insert(final XmlNodeTrx writer, final InsertPosition position, final XMLEventReader events) {
    switch (position) {
      case AS_FIRST_CHILD -> writer.insertSubtreeAsFirstChild(events, XmlNodeTrx.Commit.No);
      case AS_LEFT_SIBLING -> writer.insertSubtreeAsLeftSibling(events, XmlNodeTrx.Commit.No);
      case AS_RIGHT_SIBLING -> writer.insertSubtreeAsRightSibling(events, XmlNodeTrx.Commit.No);
      default -> throw new AssertionError();
    }
  }

  static XMLEventReader fragment(final String content) throws Exception {
    final XMLEventReader source = XmlShredder.createStringReader("<fragment>" + content + "</fragment>");
    source.nextEvent();
    source.nextEvent();
    final Queue<XMLEvent> events = new ArrayDeque<>();
    while (source.hasNext()) {
      final XMLEvent event = source.nextEvent();
      if (event.isEndElement() && event.asEndElement().getName().getLocalPart().equals("fragment")) {
        break;
      }
      events.add(event);
    }
    source.close();
    return XmlShredder.createQueueReader(events);
  }

  @Test
  void aCrashAfterTheLeadingTextPublishesNoPartialInsertion() throws Exception {
    final Path path = directory.resolve("db");
    CountSubprocess.run(directory, Crash.class, List.of(), path.toString());
    try (final var database = Databases.openXmlDatabase(path); final var session = database.beginResourceSession("r")) {
      assertEquals(1, session.getMostRecentRevisionNumber());
      assertEquals(XmlContent.of("<r>right</r>"), XmlContent.of(session));
    }
  }

  @Test
  void aFailedInsertionRestoresTheBoundaryBeforeRollbackAndReuse() throws Exception {
    final Path path = directory.resolve("failure");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r>right</r>"));
        final XMLEventReader events = failingAtTheElement(" <new/>");
        assertThrows(RuntimeException.class, () -> writer.insertSubtreeAsFirstChild(events));
        assertThrows(RuntimeException.class, writer::commit);
        writer.rollback();
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertTextAsFirstChild("x");
        writer.commit();
        assertEquals(XmlContent.of("<r>xright</r>"), XmlContent.of(session));
      }
    }
  }

  /**
   * A shredder that is called by itself is held to the same rule: half of the content is no change to
   * keep.
   */
  @Test
  void aFailedShredderBesideATextLeavesNothingToCommit() throws Exception {
    final Path path = directory.resolve("shredder");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r>right</r>"));
        final XmlShredder shredder =
            new XmlShredder.Builder(writer, failingAtTheElement(" <new/>"), InsertPosition.AS_FIRST_CHILD).build();
        assertThrows(SirixIOException.class, shredder::call);
        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();
        assertEquals(1, session.getMostRecentRevisionNumber());
        assertEquals(XmlContent.of("<r>right</r>"), XmlContent.of(session));
      }
    }
  }

  /**
   * The content is in place and only the join with the text behind it is refused, because that text
   * holds a character that XML does not know. The join has taken the text away by then, so a commit
   * would lose it.
   */
  @Test
  void aRefusedJoinWithTheTextBehindTheContentLosesNoText() throws Exception {
    final Path path = directory.resolve("join");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r>right</r>"));
        final long parent = writer.getNodeKey();
        writer.moveToFirstChild();
        final long text = writer.getNodeKey();
        // No call stores such a text any more, so it is written as a record.
        final StorageEngineWriter storage = writer.getStorageEngineWriter();
        final TextNode record = storage.prepareRecordForModification(text, IndexType.DOCUMENT, -1);
        record.setRawValue("r\u0001ght".getBytes(StandardCharsets.UTF_8));
        storage.persistRecord(record, IndexType.DOCUMENT, -1);

        assertTrue(writer.moveTo(parent));
        final XmlShredder shredder =
            new XmlShredder.Builder(writer, fragment("x"), InsertPosition.AS_FIRST_CHILD).build();
        assertThrows(SirixUsageException.class, shredder::call);
        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();
        assertEquals(1, session.getMostRecentRevisionNumber());
        assertEquals(XmlContent.of("<r>right</r>"), XmlContent.of(session));
      }
    }
  }

  /** The content, from a reader that fails when it comes to the first element. */
  private static XMLEventReader failingAtTheElement(final String content) throws Exception {
    return new EventReaderDelegate(fragment(content)) {
      @Override
      public XMLEvent nextEvent() throws XMLStreamException {
        final XMLEvent next = super.nextEvent();
        if (next.isStartElement()) {
          throw new XMLStreamException("reader failed");
        }
        return next;
      }
    };
  }

  @Test
  void insertionBeforeATextAnchorKeepsTheElementInFrontOfTheOldText() throws Exception {
    final Path path = directory.resolve("anchor");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var writer = session.beginNodeTrx(1)) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r>right</r>"));
        writer.moveToFirstChild();
        writer.insertSubtreeAsLeftSibling(fragment(" <new/>"));
        assertEquals(XmlContent.of("<r> <new/>right</r>"), XmlContent.of(session));
      }
    }
  }

  public static final class Crash {
    public static void main(final String[] args) throws Exception {
      final Path path = Path.of(args[0]);
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      final var database = Databases.openXmlDatabase(path);
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      final var session = database.beginResourceSession("r");
      final var initial = session.beginNodeTrx();
      initial.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r>right</r>"));
      initial.close();
      final var writer = session.beginNodeTrx(1);
      writer.moveToFirstChild();
      final XMLEventReader events = new EventReaderDelegate(fragment(" <new/>")) {
        @Override
        public XMLEvent nextEvent() throws XMLStreamException {
          final XMLEvent next = super.nextEvent();
          if (next.getEventType() == XMLStreamConstants.START_ELEMENT) {
            Runtime.getRuntime().halt(0);
          }
          return next;
        }
      };
      writer.insertSubtreeAsFirstChild(events);
      throw new AssertionError("Crash point was not reached");
    }
  }
}
