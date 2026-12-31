package io.sirix.service.xml.content;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlNodeTrx.Commit;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.counts.CountOracle;
import io.sirix.diff.service.FMSEImport;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexType;
import io.sirix.service.InsertPosition;
import io.sirix.service.ShredderCommit;
import io.sirix.service.xml.shredder.XMLUpdateShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.XMLEvent;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.stream.Stream;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-313: what a load stores is the content of the document, whatever way it takes. */
@Verifies("JAPI-313")
final class XmlLoadContentTest {

  private static final String RESOURCE = "document";

  private static final String SENTENCE = "<p>\u00A7 5 f\u00FCr <b>\u00E4</b> </p>";

  @TempDir
  Path directory;

  static Stream<String> documents() {
    return XmlContent.documents();
  }

  @ParameterizedTest
  @MethodSource("documents")
  void aLoadStoresTheContentOfTheDocument(final String document) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
      }
      assertEquals(XmlContent.of(document), XmlContent.of(session));
      assertDerivedValues(session);
    });
  }

  @ParameterizedTest
  @MethodSource("documents")
  void theDivisionOfTheInputDoesNotMatter(final String document) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(byteByByte(document));
      }
      assertEquals(XmlContent.of(document), XmlContent.of(session));
    });
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createQueueReader(characterByCharacter(document)));
      } catch (final IOException | XMLStreamException failure) {
        throw new AssertionError(failure);
      }
      assertEquals(XmlContent.of(document), XmlContent.of(session));
    });
  }

  @ParameterizedTest
  @MethodSource("documents")
  void anImportStagesTheSameContent(final String document) throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"), document, StandardCharsets.UTF_8);
    final Path staged = directory.resolve("staged");
    new FMSEImport().shredder(source, staged);
    assertStored(document, staged, "shredded");
  }

  @ParameterizedTest
  @MethodSource("documents")
  void theCommandLineProgramStoresTheContentOfTheDocument(final String document)
      throws IOException, XMLStreamException {
    final Path source = Files.writeString(directory.resolve("source.xml"), document, StandardCharsets.UTF_8);
    final Path target = directory.resolve("loaded");
    XmlShredder.main(source.toString(), target.toString());
    assertStored(document, target, "shredded");
  }

  /**
   * The parser of the JDK keeps white space outside the root element to itself; another may report
   * it.
   */
  @Test
  void whiteSpaceOutsideTheRootElementIsNotStored() throws IOException, XMLStreamException {
    final XMLEventFactory events = XMLEventFactory.newInstance();
    final List<XMLEvent> document =
        List.of(events.createStartDocument(), events.createIgnorableSpace("\n"), events.createCharacters(" "),
            events.createComment("a"), events.createCharacters("\n\t"), events.createStartElement("", "", "p"),
            events.createCharacters(" "), events.createEndElement("", "", "p"), events.createCharacters("\r\n"),
            events.createProcessingInstruction("b", "c"), events.createCharacters("\n"), events.createEndDocument());
    final XMLEventReader reader = XmlShredder.createQueueReader(new ArrayDeque<>(document));
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(reader);
      }
      assertEquals(XmlContent.of("<!--a--><p> </p><?b c?>"), XmlContent.of(session));
    });
  }

  /** A string is decoded already, so what its declaration says about bytes has no meaning. */
  @ParameterizedTest
  @ValueSource(strings = {"<?xml version='1.0' encoding='ISO-8859-1'?>", "<?xml version='1.0' encoding='UTF-16'?>",
      "<?xml version='1.0' encoding='US-ASCII'?>", "\uFEFF", "\uFEFF<?xml version='1.0' encoding='UTF-8'?>"})
  void aStringIsReadByItsCharacters(final String declaration) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(declaration + SENTENCE));
      }
      assertEquals(XmlContent.of(SENTENCE), XmlContent.of(session));
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"ISO-8859-1", "UTF-16", "UTF-8"})
  void aFileIsReadByTheEncodingItDeclares(final String encoding) throws IOException, XMLStreamException {
    final Path source = Files.writeString(directory.resolve("source.xml"),
        "<?xml version='1.0' encoding='" + encoding + "'?>" + SENTENCE, Charset.forName(encoding));
    final Path target = directory.resolve("loaded");
    XmlShredder.main(source.toString(), target.toString());
    assertStored(SENTENCE, target, "shredded");
  }

  /** Half of a surrogate pair is no character. It is refused and not replaced by a question mark. */
  @ParameterizedTest
  @ValueSource(strings = {"<p>a\uD83D</p>", "<p>\uDE00a</p>", "<p a='\uD83D'/>", "<p><!--\uD83D--></p>",
      "<p><?a \uD83D?></p>", "<p><![CDATA[\uD83D]]></p>"})
  void halfACharacterIsRefused(final String document) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertThrows(SirixIOException.class,
            () -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document)));
        writer.rollback();
      }
      assertEquals(List.of(), XmlContent.of(session));
    });
  }

  /** An update compares sentences, and a sentence keeps the white space at its ends. */
  @Test
  @SuppressWarnings("deprecation")
  void anUpdateKeepsTheEndsOfATextAndRefusesWhatItCannotCompare() {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        update(writer, "<p>see <b>section 5</b></p>");
        update(writer, "<p>see <b>section 5</b> of <![CDATA[ ]]>\n</p>");
        assertEquals(XmlContent.of("<p>see <b>section 5</b> of  \n</p>"), XmlContent.of(session));
        assertThrows(SirixUsageException.class, () -> update(writer, "<p>see <b>section 5</b><!--c--></p>"));
        writer.rollback();
        assertThrows(SirixUsageException.class, () -> update(writer, "<p>see <b>section 5</b><?c?></p>"));
        writer.rollback();
      }
    });
  }

  @SuppressWarnings("deprecation")
  private void update(final XmlNodeTrx writer, final String document) {
    writer.moveToDocumentRoot();
    new XMLUpdateShredder(writer, XmlShredder.createStringReader(document), InsertPosition.AS_FIRST_CHILD,
        directory.toFile(), ShredderCommit.COMMIT).call();
  }

  @Test
  void theCommandLineProgramLeavesCommentsAndInstructionsOutWhenAsked() throws IOException, XMLStreamException {
    final Path source = Files.writeString(directory.resolve("source.xml"), "<!--a--><p> b<!--c--><?d?> </p><?e?>");
    final Path target = directory.resolve("loaded");
    XmlShredder.main(source.toString(), target.toString(), "false");
    assertStored("<p> b </p>", target, "shredded");
  }

  @ParameterizedTest
  @EnumSource(value = InsertPosition.class, names = {"AS_FIRST_CHILD", "AS_LEFT_SIBLING", "AS_RIGHT_SIBLING"})
  void theItemsOfALoadStandTogetherAtTheirPosition(final InsertPosition position) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><x/><anchor><y/></anchor><z/></r>"));
        moveToAnchor(writer);
        final XMLEventReader reader = XmlShredder.createStringReader(XmlContent.LAW);
        switch (position) {
          case AS_FIRST_CHILD -> writer.insertSubtreeAsFirstChild(reader, Commit.No);
          case AS_LEFT_SIBLING -> writer.insertSubtreeAsLeftSibling(reader, Commit.No);
          case AS_RIGHT_SIBLING -> writer.insertSubtreeAsRightSibling(reader, Commit.No);
          default -> throw new AssertionError(position);
        }
        assertEquals("p", writer.getName().getLocalName(), "the cursor stands on the loaded element");
        writer.commit();
      }
      final String expected = switch (position) {
        case AS_FIRST_CHILD -> "<r><x/><anchor>" + XmlContent.LAW + "<y/></anchor><z/></r>";
        case AS_LEFT_SIBLING -> "<r><x/>" + XmlContent.LAW + "<anchor><y/></anchor><z/></r>";
        case AS_RIGHT_SIBLING -> "<r><x/><anchor><y/></anchor>" + XmlContent.LAW + "<z/></r>";
        default -> throw new AssertionError(position);
      };
      assertEquals(XmlContent.of(expected), XmlContent.of(session));
      assertDerivedValues(session);
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"<r><x/><anchor/><z/></r>", "<r><anchor/><z/></r>"})
  void aReplacedNodeGivesWayToAllItems(final String before) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(before));
        moveToAnchor(writer);
        writer.replaceNode(XmlShredder.createStringReader(XmlContent.LAW));
        writer.commit();
      }
      assertEquals(XmlContent.of(before.replace("<anchor/>", XmlContent.LAW)), XmlContent.of(session));
      assertDerivedValues(session);
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"<q/>", "<!--a--><q/>", "<?a?><q/>"})
  void aLoadWithAnElementIsRefusedBesideTheRoot(final String document) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<p/>"));
        for (final InsertPosition position : List.of(InsertPosition.AS_LEFT_SIBLING, InsertPosition.AS_RIGHT_SIBLING)) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          final XMLEventReader reader = XmlShredder.createStringReader(document);
          assertThrows(IllegalStateException.class, () -> {
            if (position == InsertPosition.AS_LEFT_SIBLING) {
              writer.insertSubtreeAsLeftSibling(reader);
            } else {
              writer.insertSubtreeAsRightSibling(reader);
            }
          });
          writer.rollback();
        }
      }
      assertEquals(XmlContent.of("<p/>"), XmlContent.of(session));
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"<p>a</p>b", "<p/><q/>", "<p/><!--", "<p/><?xml version='1.0'?>", "<p/>&amp;"})
  void aDocumentThatIsNotWellFormedBehindItsRootStoresNothing(final String document) {
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final XMLEventReader reader = XmlShredder.createStringReader(document);
        assertThrows(SirixIOException.class, () -> writer.insertSubtreeAsFirstChild(reader));
        writer.rollback();
      }
      assertEquals(List.of(), XmlContent.of(session));
    });
  }

  @Test
  void aReaderInsideALongerStreamGivesOneElement() {
    withResource(session -> {
      final XMLEventReader reader = XmlShredder.createStringReader("<r>x<a> 1 </a> y <!--z--><b/></r>");
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        for (int i = 0; i < 3; i++) {
          reader.nextEvent();
        }
        assertTrue(reader.peek().isStartElement());
        writer.insertSubtreeAsFirstChild(reader);
        assertEquals(" y ", reader.nextEvent().asCharacters().getData(), "the reader stands behind the element");
      } catch (final XMLStreamException failure) {
        throw new AssertionError(failure);
      }
      assertEquals(XmlContent.of("<a> 1 </a>"), XmlContent.of(session));
    });
  }

  @Test
  void aTextAtTheEndOfAnEventQueueIsStored() {
    withResource(session -> {
      final XMLEventFactory events = XMLEventFactory.newInstance();
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("p"));
        final Queue<XMLEvent> queue =
            new ArrayDeque<>(List.of(events.createCharacters(" a"), events.createCData("b ")));
        writer.insertSubtreeAsFirstChild(XmlShredder.createQueueReader(queue));
      } catch (final IOException | XMLStreamException failure) {
        throw new AssertionError(failure);
      }
      assertEquals(XmlContent.of("<p> ab </p>"), XmlContent.of(session));
    });
  }

  @Test
  void aReferenceTheLoaderDoesNotReplaceFailsTheLoad() throws XMLStreamException {
    final XMLInputFactory factory = XMLInputFactory.newInstance();
    factory.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, false);
    final XMLEventReader reader =
        factory.createXMLEventReader(new StringReader("<!DOCTYPE p [<!ENTITY amount '5'>]><p>pay &amount; EUR</p>"));
    withResource(session -> {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final SirixUsageException refused =
            assertThrows(SirixUsageException.class, () -> writer.insertSubtreeAsFirstChild(reader));
        assertTrue(String.valueOf(refused.getMessage()).contains("amount"), refused.getMessage());
        writer.rollback();
      }
      assertEquals(List.of(), XmlContent.of(session));
    });
  }

  private static void moveToAnchor(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    while (!"anchor".equals(writer.getName().getLocalName())) {
      assertTrue(writer.moveToRightSibling());
    }
  }

  /** The hash and the descendant count of every node are those of the stored tree. */
  private static void assertDerivedValues(final XmlResourceSession session) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertStoredHashesEqualFullRehash(key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
          "after the load");
      CountOracle.assertExact(reader, "after the load");
    }
  }

  private static void assertStored(final String document, final Path databasePath, final String resource) {
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath);
        final XmlResourceSession session = database.beginResourceSession(resource)) {
      assertEquals(XmlContent.of(document), XmlContent.of(session));
    }
  }

  /** A stream that hands out one byte per call, as a slow network does. */
  private static XMLEventReader byteByByte(final String document) {
    final InputStream source = new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8)) {
      @Override
      public synchronized int read(final byte[] target, final int offset, final int length) {
        return super.read(target, offset, Math.min(length, 1));
      }
    };
    final XMLInputFactory factory = XMLInputFactory.newInstance();
    factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    try {
      return factory.createXMLEventReader(source);
    } catch (final XMLStreamException failure) {
      throw new AssertionError(failure);
    }
  }

  /** The events of the document, with every text divided into its characters. */
  private static Queue<XMLEvent> characterByCharacter(final String document) {
    final XMLEventFactory factory = XMLEventFactory.newInstance();
    final List<XMLEvent> events = new ArrayList<>();
    final XMLEventReader reader = XmlShredder.createStringReader(document);
    try {
      while (reader.hasNext()) {
        final XMLEvent event = reader.nextEvent();
        if (event.getEventType() == XMLStreamConstants.CHARACTERS || event.getEventType() == XMLStreamConstants.CDATA) {
          for (final char character : event.asCharacters().getData().toCharArray()) {
            events.add(events.size() % 2 == 0
                ? factory.createCharacters(String.valueOf(character))
                : factory.createCData(String.valueOf(character)));
          }
        } else {
          events.add(event);
        }
      }
    } catch (final XMLStreamException failure) {
      throw new AssertionError(failure);
    }
    return new ArrayDeque<>(events);
  }

  @FunctionalInterface
  private interface SessionTest {
    void run(XmlResourceSession session);
  }

  private int resources;

  private void withResource(final SessionTest test) {
    final Path databasePath = directory.resolve("database" + resources++);
    Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.ROLLING).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        test.run(session);
      }
    }
  }
}
