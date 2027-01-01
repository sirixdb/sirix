package io.sirix.service.xml.content;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.XMLEvent;
import javax.xml.stream.util.EventReaderDelegate;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-318, the option: texts of white space only are left out, and no other character is. */
@Verifies("JAPI-318")
final class XmlWhitespaceOnlyTextOptionTest {

  private static final XMLEventFactory EVENTS = XMLEventFactory.newInstance();

  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false, value = {
      "<p>\\n  <b> a </b>\\n\\t<b/>\\r\\n</p>|<p><b> a </b><b/></p>", "<p>see <b>x</b> of</p>|<p>see <b>x</b> of</p>",
      "<p><b>a</b> <i>b</i></p>|<p><b>a</b><i>b</i></p>",
      // the run decides, not its parts
      "<p> <![CDATA[ ]]>&#32;&#13;&#10;&#9;</p>|<p/>", "<p> <![CDATA[ ]]>a</p>|<p>  a</p>",
      "<p>a <![CDATA[ ]]> </p>|<p>a   </p>", "<p> <!--c--> x <?i?> </p>|<p><!--c--> x <?i?></p>",
      // no other character is white space
      "<p>\u00A0</p>|<p>\u00A0</p>", "<p>\u2003</p>|<p>\u2003</p>", "<p>\u0085</p>|<p>\u0085</p>",
      // comments, instructions and attribute values are no texts
      "<!-- --><p a=' '><!-- --><?i  ?></p>|<!-- --><p a=' '><!-- --><?i ?></p>",
      // xml:space
      "<p> <q xml:space='preserve'> <r> </r> </q> </p>|<p><q xml:space='preserve'> <r> </r> </q></p>",
      "<p xml:space='preserve'> <q xml:space='default'> <r> </r> </q> </p>"
          + "|<p xml:space='preserve'> <q xml:space='default'><r/></q> </p>",
      "<p xml:space='preserve'> <q xml:space='other'> </q> </p>|<p xml:space='preserve'> <q xml:space='other'> </q> </p>",
      "<p space='preserve'> <q/> </p>|<p space='preserve'><q/></p>"})
  void onlyTextOfWhiteSpaceOnlyIsLeftOut(final String document, final String expected) throws XMLStreamException {
    final String given = document.replace("\\n", "\n").replace("\\t", "\t").replace("\\r", "\r");
    assertEquals(XmlContent.of(expected),
        load(XmlShredder.dropWhitespaceOnlyText(XmlShredder.createStringReader(given))));
  }

  @Test
  void aReaderWithoutTheOptionKeepsTheText() throws XMLStreamException {
    assertEquals(XmlContent.of("<p> <b/> </p>"), load(XmlShredder.createStringReader("<p> <b/> </p>")));
  }

  @Test
  void aTextThatEndsTheEventsIsDecidedAsAnyOther() throws IOException, XMLStreamException {
    assertEquals(List.of(), events(EVENTS.createCharacters(" "), EVENTS.createCharacters("\n")));
    assertEquals(List.of(" ", "a", " "),
        events(EVENTS.createCharacters(" "), EVENTS.createCData("a"), EVENTS.createCharacters(" ")));
  }

  @Test
  void theReaderKeepsTheContractOfItsInterface() throws XMLStreamException {
    final XMLEventReader reader = XmlShredder.dropWhitespaceOnlyText(
        XmlShredder.createStringReader("<p> <b> <c>x<![CDATA[ y ]]></c> </b> t<d/> </p>"));
    assertEquals(false, reader.getProperty(XMLInputFactory.SUPPORT_DTD), "a property of the parser");
    assertTrue(reader.nextEvent().isStartDocument());
    assertTrue(reader.nextTag().isStartElement());
    assertEquals("b", reader.nextTag().asStartElement().getName().getLocalPart());
    assertEquals("c", reader.peek().asStartElement().getName().getLocalPart());
    assertEquals("c", ((XMLEvent) reader.next()).asStartElement().getName().getLocalPart());
    assertEquals("x y ", reader.getElementText());
    assertTrue(reader.nextTag().isEndElement());
    assertThrows(XMLStreamException.class, reader::nextTag);
    assertEquals("d", reader.nextTag().asStartElement().getName().getLocalPart());
    assertEquals("", reader.getElementText());
    assertTrue(reader.nextTag().isEndElement());
    assertTrue(reader.nextEvent().isEndDocument());
    assertFalse(reader.hasNext());
    assertNull(reader.peek());
    assertThrows(NoSuchElementException.class, reader::nextEvent);
    assertThrows(NoSuchElementException.class, reader::next);
    reader.close();
  }

  @Test
  void anElementWithMoreThanTextHasNoElementText() throws XMLStreamException {
    final XMLEventReader reader = XmlShredder.dropWhitespaceOnlyText(XmlShredder.createStringReader("<p>a<b/></p>"));
    reader.nextEvent();
    reader.nextEvent();
    assertThrows(XMLStreamException.class, reader::getElementText);
  }

  @Test
  void aFailureOfTheParserIsReported() throws XMLStreamException {
    final XMLEventReader reader = XmlShredder.dropWhitespaceOnlyText(XmlShredder.createStringReader("<p> <b></p>"));
    for (int i = 0; i < 3; i++) {
      reader.nextEvent();
    }
    assertTrue(reader.hasNext(), "the failure is still to come");
    assertThrows(XMLStreamException.class, reader::nextEvent);
    assertThrows(NoSuchElementException.class, reader::next);
    assertThrows(SirixIOException.class,
        () -> load(XmlShredder.dropWhitespaceOnlyText(XmlShredder.createStringReader("<p> <b></p>"))));
  }

  /** The caller has no other reader to close, so closing this one closes the one behind it. */
  @Test
  void closingTheReaderClosesItsSource() throws XMLStreamException {
    final AtomicInteger closed = new AtomicInteger();
    final XMLEventReader source = new EventReaderDelegate(XmlShredder.createStringReader("<p/>")) {
      @Override
      public void close() throws XMLStreamException {
        closed.incrementAndGet();
        super.close();
      }
    };
    XmlShredder.dropWhitespaceOnlyText(source).close();
    assertEquals(1, closed.get());
  }

  @Test
  void aMissingReaderIsRefused() {
    assertThrows(NullPointerException.class, () -> XmlShredder.dropWhitespaceOnlyText(null));
  }

  private static List<String> events(final XMLEvent... events) throws IOException, XMLStreamException {
    final Queue<XMLEvent> queue = new ArrayDeque<>(List.of(events));
    final XMLEventReader reader = XmlShredder.dropWhitespaceOnlyText(XmlShredder.createQueueReader(queue));
    final List<String> parts = new ArrayList<>();
    while (reader.hasNext()) {
      parts.add(reader.nextEvent().asCharacters().getData());
    }
    return parts;
  }

  private List<String> load(final XMLEventReader reader) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("document").build());
      try (final XmlResourceSession session = database.beginResourceSession("document")) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(reader);
        }
        return XmlContent.of(session);
      }
    }
  }
}
