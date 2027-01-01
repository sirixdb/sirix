package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import javax.xml.stream.XMLEventFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.events.XMLEvent;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-318, <em>Work</em>: a text is stored as the parser gave it. It is not copied on its way, and
 * white space at its ends or in all of it costs nothing more than any other character.
 *
 * <p>
 * Each figure is what one more element with its text costs: the difference of a load of 8,000 and
 * one of 2,000 of them, divided by 6,000. The events exist before the load, so no work of the
 * parser is counted. The lane has no top compilation tier (CONV-306), and the figures repeat to the
 * byte.
 * </p>
 */
@Isolated
@DisplayName("An XML load does not copy its texts, whatever their white space")
final class XmlLoadAllocationBudgetTest {

  private static final int SMALL = 2_000;

  private static final int LARGE = 8_000;

  private static final int WARM_UP_LOADS = 3;

  /** Allowed for the pages that a larger load touches; far less than the smallest object. */
  private static final double TOLERANCE_BYTES = 1.0;

  /**
   * What a text of six characters may add to its element: its record, its place in the page and the
   * bytes of its value. It adds 210; until 2026-12-30 it added 257, 48 of them for a trimmed copy.
   */
  private static final double BYTES_PER_TEXT = 216.0;

  /** What an element without a text may cost. It costs 665.6 as it did before 2026-12-30. */
  private static final double BYTES_PER_ELEMENT = 672.0;

  @TempDir
  Path directory;

  private int databases;

  @Test
  @Verifies("JAPI-318")
  void whiteSpaceCostsWhatAnyCharacterCosts() throws Exception {
    final double plain = bytesPerElement("abcdef", false);
    final double element = bytesPerElement("", false);
    final String figures = "element " + element + ", with a text " + plain;
    assertTrue(element > 0 && plain > element, figures);
    assertTrue(element <= BYTES_PER_ELEMENT, figures);
    assertTrue(plain - element <= BYTES_PER_TEXT, figures);
    assertEquals(plain, bytesPerElement(" bcde ", false), TOLERANCE_BYTES, "white space at the ends of each text");
    assertEquals(plain, bytesPerElement("      ", false), TOLERANCE_BYTES, "texts of white space only");
  }

  /** The option holds back only a text it may have to leave out, and copies none. */
  @Test
  @Verifies("JAPI-318")
  void theOptionCopiesNoTextEither() throws Exception {
    final double plain = bytesPerElement("abcdef", false);
    assertEquals(plain, bytesPerElement("abcdef", true), TOLERANCE_BYTES, "a text without white space");
    assertEquals(plain, bytesPerElement(" bcde ", true), TOLERANCE_BYTES, "a text that keeps its ends");
    assertEquals(bytesPerElement("", false), bytesPerElement("      ", true), TOLERANCE_BYTES, "a text left out");
  }

  private double bytesPerElement(final String text, final boolean dropping) throws Exception {
    ZeroAllocationBudget.checkLane(ZeroAllocationBudget.Lane.NO_TOP_TIER);
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    for (int i = 0; i < WARM_UP_LOADS; i++) {
      load(bean, text, SMALL, dropping);
    }
    final long small = load(bean, text, SMALL, dropping);
    load(bean, text, LARGE, dropping);
    return (load(bean, text, LARGE, dropping) - small) / (double) (LARGE - SMALL);
  }

  private long load(final ThreadMXBean bean, final String text, final int elements, final boolean dropping)
      throws Exception {
    final Path path = directory.resolve("database" + databases++);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("document").hashType(HashType.ROLLING).build());
      try (final var session = database.beginResourceSession("document");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        final XMLEventReader reader = reader(text, elements, dropping);
        final long thread = Thread.currentThread().threadId();
        final long before = bean.getThreadAllocatedBytes(thread);
        writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
        final long bytes = bean.getThreadAllocatedBytes(thread) - before;
        final int textsPerElement = text.isEmpty() || dropping && text.isBlank()
            ? 0
            : 1;
        assertEquals(1L + elements * (1L + textsPerElement), writer.getMaxNodeKey(), "the stored nodes");
        writer.rollback();
        return bytes;
      }
    }
  }

  private static XMLEventReader reader(final String text, final int elements, final boolean dropping)
      throws IOException, XMLStreamException {
    final XMLEventFactory factory = XMLEventFactory.newInstance();
    final List<XMLEvent> events = new ArrayList<>(3 * elements + 2);
    events.add(factory.createStartElement("", "", "r"));
    for (int i = 0; i < elements; i++) {
      events.add(factory.createStartElement("", "", "t"));
      if (!text.isEmpty()) {
        events.add(factory.createCharacters(text));
      }
      events.add(factory.createEndElement("", "", "t"));
    }
    events.add(factory.createEndElement("", "", "r"));
    final XMLEventReader reader = XmlShredder.createQueueReader(new ArrayDeque<>(events));
    return dropping
        ? XmlShredder.dropWhitespaceOnlyText(reader)
        : reader;
  }
}
