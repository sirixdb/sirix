package io.sirix.service.xml.content;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.serialize.SAXSerializer;
import io.sirix.service.xml.serialize.StAXSerializer;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.xml.sax.helpers.DefaultHandler;

import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.XMLEvent;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** JAPI-319: a document that is written out has the content that is stored. */
@Verifies("JAPI-319")
final class XmlWriteContentTest {

  @TempDir
  Path directory;

  static Stream<String> documents() {
    return XmlLoadContentTest.documents();
  }

  @ParameterizedTest
  @MethodSource("documents")
  void theXmlTextHasTheStoredContent(final String document) {
    assertEquals(XmlContent.of(document), XmlContent.of(write(document, XmlWriteContentTest::xml)));
  }

  @ParameterizedTest
  @MethodSource("documents")
  void theSaxEventsHaveTheStoredContent(final String document) {
    final XmlContent.Collector events = new XmlContent.Collector();
    write(document, session -> {
      new SAXSerializer(session, events, session.getMostRecentRevisionNumber()).call();
      return null;
    });
    assertEquals(XmlContent.of(document), events.items);
  }

  @ParameterizedTest
  @MethodSource("documents")
  void theStaxEventsHaveTheStoredContent(final String document) {
    write(document, session -> {
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx();
          final Database<XmlResourceSession> target = database(directory.resolve("target"));
          final XmlResourceSession targetSession = target.beginResourceSession("document")) {
        try (final XmlNodeTrx writer = targetSession.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(new StAXSerializer(reader, false));
        }
        assertEquals(XmlContent.of(document), XmlContent.of(targetSession));
      }
      return null;
    });
  }

  @ParameterizedTest
  @MethodSource("documents")
  void theNextStaxEventCanBeSeenBeforeItIsTaken(final String document) {
    write(document, session -> {
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        final XMLEventReader events = new StAXSerializer(reader, false);
        while (events.hasNext()) {
          final String seen = describe(events.peek());
          assertEquals(seen, describe(events.nextEvent()));
        }
      } catch (final XMLStreamException failure) {
        throw new AssertionError(failure);
      }
      return null;
    });
  }

  @Test
  void aHandlerThatKnowsNoCommentsDoesNotGetThemAsText() {
    final StringBuilder text = new StringBuilder();
    write("<p>a<!-- b --> c</p>", session -> {
      new SAXSerializer(session, new DefaultHandler() {
        @Override
        public void characters(final char[] characters, final int start, final int length) {
          text.append(characters, start, length);
        }
      }, session.getMostRecentRevisionNumber()).call();
      return null;
    });
    assertEquals("a c", text.toString());
  }

  /** Line breaks and indentation come only between the children of an element without a text. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = false,
      value = {"<p>see <b>x</b> of</p>|<p>see <b>x</b> of</p>\\n", "<p><b>x</b> of</p>|<p><b>x</b> of</p>\\n",
          "<p><b/><i/>a</p>|<p><b/><i/>a</p>\\n", "<p><b>a</b> <i>b</i></p>|<p><b>a</b> <i>b</i></p>\\n",
          "<p>a<b><i/><u><!--c--></u></b></p>|<p>a<b><i/><u><!--c--></u></b></p>\\n",
          "<p>\\n  <b/>\\n</p>|<p>\\n  <b/>\\n</p>\\n",
          "<p><b>a</b><i>b</i></p>|<p>\\n  <b>a</b>\\n  <i>b</i>\\n</p>\\n",
          "<p><q>a<b/></q><q><b/></q></p>|<p>\\n  <q>a<b/></q>\\n  <q>\\n    <b/>\\n  </q>\\n</p>\\n",
          "<p><!--c--><?i d?></p>|<p>\\n  <!--c-->\\n  <?i d?>\\n</p>\\n", "<p/>|<p/>\\n"})
  void prettyPrintingAddsNothingToASentence(final String document, final String expected) {
    final String given = document.replace("\\n", "\n");
    assertEquals(expected.replace("\\n", "\n") + "\n", write(given, session -> {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      XmlSerializer.newBuilder(session, out).prettyPrint().build().call();
      // The line ends it adds are those of the platform; a line feed of the document stays one.
      return out.toString(StandardCharsets.UTF_8).replace(System.lineSeparator(), "\n");
    }));
  }

  private static String xml(final XmlResourceSession session) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static String describe(final XMLEvent event) {
    if (event.isStartElement()) {
      return "start " + event.asStartElement().getName();
    }
    if (event.isEndElement()) {
      return "end " + event.asEndElement().getName();
    }
    return event.getEventType() + " " + event;
  }

  private String write(final String document, final Function<XmlResourceSession, String> output) {
    try (final Database<XmlResourceSession> database = database(directory.resolve("source"));
        final XmlResourceSession session = database.beginResourceSession("document")) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
      }
      return output.apply(session);
    }
  }

  private static Database<XmlResourceSession> database(final Path path) {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("document").build());
    return database;
  }
}
