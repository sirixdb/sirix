/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Observes one streaming import for TXN-904, TXN-905 and TXN-907: re-reads of pages the transaction
 * had already written out (the engine's existing {@code durableDocumentRecordReads} counter, plus
 * the seam's {@code importReReads}), pin events, the peak of frontier pages in the pinned region,
 * and the single WARN summary an exhausted reservation must log when the import ends.
 */
public final class ImportProbe implements AutoCloseable {

  /** TXN-904's summary line: "reservation exhausted at depth N, M pages re-read". */
  public static final Pattern WARNING = Pattern.compile("reservation exhausted at depth (\\d+), (\\d+) pages re-read");

  private final ListAppender<ILoggingEvent> events = new ListAppender<>();

  private final Logger root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);

  private ImportProbe() {
    events.start();
    root.addAppender(events);
    StorageEpochTestSupport.resetRecordCaptureCounters();
    CountSeam.resetDiagnostics();
  }

  /** Starts observing; counters are reset. */
  public static ImportProbe start() {
    return new ImportProbe();
  }

  /** Reads of pages the writer had written out, as the engine counts them today. */
  public long durableReReads() {
    return StorageEpochTestSupport.durableDocumentRecordReads();
  }

  /** The exhaustion WARN summaries logged so far. */
  public List<Matcher> warnings() {
    final List<Matcher> found = new ArrayList<>();
    for (final ILoggingEvent event : events.list) {
      if (event.getLevel() == Level.WARN) {
        final Matcher matcher = WARNING.matcher(event.getFormattedMessage());
        if (matcher.find()) {
          found.add(matcher);
        }
      }
    }
    return found;
  }

  /** A fitting import: zero re-reads by either counter and no exhaustion warning (TXN-904). */
  public void assertFits(final String context) {
    assertEquals(0, durableReReads(), context + ": a fitting import re-reads no page it wrote");
    assertEquals(0, CountSeam.importReReads(), context + ": a fitting import makes zero exhaustion re-reads");
    assertEquals(-1, CountSeam.importExhaustionDepth(), context + ": the reservation was not exhausted");
    assertTrue(warnings().isEmpty(), context + ": no exhaustion warning");
    assertTrue(CountSeam.importPinnedFrontierPagesPeak() <= CountSeam.importReservationFrames(),
        context + ": pinned frontier pages stay within the reservation");
  }

  /**
   * An exhausted import: exactly one WARN summary naming the first exhaustion depth and every counted
   * re-read; the counted re-reads are positive (the tiny reservation must exercise the path).
   */
  public void assertExhaustedAndReported(final String context) {
    final long reReads = CountSeam.importReReads();
    assertTrue(reReads > 0, context + ": the tiny reservation forces counted re-reads");
    final List<Matcher> warnings = warnings();
    assertEquals(1, warnings.size(), context + ": one WARN summary when the import ends");
    assertEquals(CountSeam.importExhaustionDepth(), Integer.parseInt(warnings.get(0).group(1)),
        context + ": the summary names the first exhaustion depth");
    assertEquals(reReads, Long.parseLong(warnings.get(0).group(2)), context + ": the summary counts every re-read");
  }

  @Override
  public void close() {
    root.detachAppender(events);
    events.stop();
  }
}
