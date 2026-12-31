package io.sirix.query.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.QNm;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.query.node.XmlDocumentParser;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-320, <em>Work</em>: what the store functions pay for the events of a document without a
 * document type definition. The figures are those of one more element with two attributes and a
 * text.
 */
@Isolated
@DisplayName("The parser of the store functions allocates names and values and nothing else per element")
final class XmlDocumentParserAllocationBudgetTest {

  private static final int WARM_UP_READS = 100;

  private static final int SMALL = 1_000;

  private static final int LARGE = 3_000;

  /** It costs 288. Until 2026-12-31, when a SAX parser read these documents, it cost 336. */
  private static final double BYTES_PER_ELEMENT = 288.0;

  /** An empty document costs 18,920. It cost 31,392. */
  private static final long BYTES_PER_DOCUMENT = 20_000;

  @Test
  @Verifies("JAPI-320")
  void aDocumentWithoutADefinitionStaysCheap() {
    final long empty = allocated(0);
    final double element = (allocated(LARGE) - allocated(SMALL)) / (double) (LARGE - SMALL);
    assertTrue(element > 0 && element <= BYTES_PER_ELEMENT + 1, "bytes per element: " + element);
    assertTrue(empty <= BYTES_PER_DOCUMENT, "bytes per document: " + empty);
  }

  private static long allocated(final int elements) {
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final String document =
        "<?xml version='1.0'?><r xmlns:q='u'>" + "<e a='1' q:b='2'>text</e>".repeat(elements) + "</r>";
    long least = Long.MAX_VALUE;
    for (int i = 0; i < WARM_UP_READS; i++) {
      final Counting handler = new Counting();
      final long before = counter.getCurrentThreadAllocatedBytes();
      new XmlDocumentParser(document).parse(handler);
      least = Math.min(least, counter.getCurrentThreadAllocatedBytes() - before);
      assertEquals(1 + 4L * elements, handler.items);
    }
    return least;
  }

  /** Counts what it is told and keeps nothing. */
  private static final class Counting implements NodeSubtreeHandler {

    private long items;

    @Override
    public void startElement(final QNm name) {
      items++;
    }

    @Override
    public void attribute(final QNm name, final Atomic value) {
      items++;
    }

    @Override
    public void text(final Atomic content) {
      items++;
    }

    @Override
    public void begin() {}

    @Override
    public void end() {}

    @Override
    public void fail() {}

    @Override
    public void beginFragment() {}

    @Override
    public void endFragment() {}

    @Override
    public void startDocument() {}

    @Override
    public void endDocument() {}

    @Override
    public void startMapping(final String prefix, final String uri) {}

    @Override
    public void endMapping(final String prefix) {}

    @Override
    public void endElement(final QNm name) {}

    @Override
    public void comment(final Atomic content) {}

    @Override
    public void processingInstruction(final QNm target, final Atomic content) {}
  }
}
