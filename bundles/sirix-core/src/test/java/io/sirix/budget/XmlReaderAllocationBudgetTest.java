package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.service.xml.shredder.XmlDocumentReaders;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.xml.sax.InputSource;

import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamException;
import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-320, <em>Work</em>: a document without a document type definition is read as if there were
 * no such thing. The parser of the JDK, configured to ignore definitions as every load did until
 * 2026-12-31, is the measure: an element costs the same to the byte, and a document no more. A
 * document with a definition is read twice only as far as the definition goes.
 */
@Isolated
@DisplayName("A document without a DTD costs what it cost before there was a rule about DTDs")
final class XmlReaderAllocationBudgetTest {

  private static final int WARM_UP_READS = 100;

  private static final int SMALL = 1_000;

  private static final int LARGE = 3_000;

  /** What a parser of the JDK reads at once. */
  private static final int PARSER_BUFFER = 8_192;

  @FunctionalInterface
  private interface Opener {
    XMLEventReader open(String document) throws XMLStreamException;
  }

  @Test
  @Verifies("JAPI-320")
  void anElementCostsTheSameToTheByte() throws XMLStreamException {
    ZeroAllocationBudget.checkLane(ZeroAllocationBudget.Lane.NO_TOP_TIER);
    assertNoDearer(document -> plain().createXMLEventReader(new StringReader(document)),
        XmlShredder::createStringReader);
    assertNoDearer(document -> plain().createXMLEventReader(bytes(document)),
        document -> XmlShredder.createStreamReader(bytes(document)));
    // Sources of a program: until 2026-12-31 a mark on such a reader allocated 4 GiB for a document.
    assertNoDearer(document -> plain().createXMLEventReader(new BufferedReader(new StringReader(document))),
        document -> opened(new InputSource(new BufferedReader(new StringReader(document)))));
    assertNoDearer(document -> plain().createXMLEventReader(new BufferedInputStream(bytes(document))),
        document -> opened(new InputSource(new BufferedInputStream(bytes(document)))));
  }

  private static XMLEventReader opened(final InputSource source) throws XMLStreamException {
    return XMLInputFactory.newDefaultFactory().createXMLEventReader(XmlDocumentReaders.open(source, false));
  }

  private static void assertNoDearer(final Opener before, final Opener now) throws XMLStreamException {
    final long[] expected = {allocated(before, 0), allocated(before, SMALL), allocated(before, LARGE)};
    final long[] actual = {allocated(now, 0), allocated(now, SMALL), allocated(now, LARGE)};
    assertTrue(expected[2] > expected[1] && expected[1] > expected[0], "the counter counts");
    assertEquals(expected[2] - expected[1], actual[2] - actual[1], "bytes for " + (LARGE - SMALL) + " more elements");
    assertTrue(actual[0] <= expected[0], "a document: " + actual[0] + " instead of " + expected[0]);
  }

  /**
   * The bytes a reader takes from its source: no document is read ahead, and none twice as a whole.
   */
  @Test
  @Verifies("JAPI-320")
  void onlyTheDefinitionIsReadTwice() throws XMLStreamException {
    final String content = content(20_000);
    final String comment = "<!--" + "c".repeat(20_000) + "-->";
    assertTrue(taken(content) <= content.length() + PARSER_BUFFER, "without a definition");
    final String definition = "<!DOCTYPE r [" + comment + "<!ATTLIST e b CDATA 'd'>]>";
    final long taken = taken(definition + content);
    assertTrue(taken > definition.length() + content.length(), "the definition is read by both parsers");
    assertTrue(taken <= 3L * definition.length() + content.length() + 3L * PARSER_BUFFER, "taken: " + taken);
  }

  private static long taken(final String document) throws XMLStreamException {
    final long[] taken = {0};
    final InputStream source = new ByteArrayInputStream(document.getBytes(StandardCharsets.US_ASCII)) {
      @Override
      public synchronized int read() {
        taken[0]++;
        return super.read();
      }

      @Override
      public synchronized int read(final byte[] target, final int offset, final int length) {
        final int count = super.read(target, offset, length);
        taken[0] += Math.max(count, 0);
        return count;
      }
    };
    drain(XmlShredder.createStreamReader(source));
    return taken[0];
  }

  private static long allocated(final Opener opener, final int elements) throws XMLStreamException {
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final String document = "<?xml version='1.0'?>\n<!-- a comment -->\n" + content(elements);
    for (int i = 0; i < WARM_UP_READS; i++) {
      drain(opener.open(document));
    }
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 5; i++) {
      final long before = counter.getCurrentThreadAllocatedBytes();
      drain(opener.open(document));
      least = Math.min(least, counter.getCurrentThreadAllocatedBytes() - before);
    }
    return least;
  }

  private static String content(final int elements) {
    return "<r xmlns:q='u'>" + "<e a='1' q:b='2'>text</e>".repeat(elements) + "</r>";
  }

  private static void drain(final XMLEventReader reader) throws XMLStreamException {
    while (reader.hasNext()) {
      reader.nextEvent();
    }
    reader.close();
  }

  private static InputStream bytes(final String document) {
    return new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8));
  }

  private static XMLInputFactory plain() {
    final XMLInputFactory factory = XMLInputFactory.newInstance();
    factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
    factory.setProperty(XMLInputFactory.IS_REPLACING_ENTITY_REFERENCES, true);
    return factory;
  }
}
