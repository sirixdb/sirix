package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexWriter;
import io.sirix.index.interval.ValidTimeIntervalIndexWriter.Interval;
import io.sirix.utils.UtcTimestampParser;
import io.sirix.utils.UtcTimestampParser.ParsedInstant;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Canonical valid-time bounds allocate only the interval retained by index maintenance. The parser's
 * exact zero is measured on {@link ZeroAllocationBudget} (CONV-306); the writer's owned result and
 * the general parser are relative witnesses on the same counter, not exact-zero budgets.
 */
@Isolated
final class ValidTimeTimestampAllocationBudgetTest {
  private static final int ITERATIONS = 40_000;
  private static final String[] INPUTS =
      {"2024-02-29T12:34:56Z", "2024-02-29T12:34:56.1Z", "2024-02-29T12:34:56.12Z", "2024-02-29T12:34:56.123Z",
          "2024-02-29T12:34:56.1234Z", "2024-02-29T12:34:56.12345Z", "2024-02-29T12:34:56.123456Z",
          "2024-02-29T12:34:56.1234567Z", "2024-02-29T12:34:56.12345678Z", "2024-02-29T12:34:56.123456789Z"};
  private static volatile long epochSink;
  private static volatile Instant instantSink;
  private static volatile Interval intervalSink;

  @Test
  void warmedWriterParsingHasNoTemporaryAllocationWithAnAllocatingControl() throws Exception {
    final ParsedInstant from = new ParsedInstant();
    final ParsedInstant to = new ParsedInstant();
    UtcTimestampParser.parseNullable("2025-01-01T00:00:00Z", to);
    final IntervalDomain domain = new IntervalDomain();
    final ValidTimeIntervalIndexWriter writer =
        new ValidTimeIntervalIndexWriter(null, null, null, null, domain, "vf", "vt");

    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "the production parseNullable path", ITERATIONS, 3, (operations, plantedObjects) -> {
          long parsed = 0;
          for (int i = 0; i < operations; i++) {
            UtcTimestampParser.parseNullable(INPUTS[i % INPUTS.length], from);
            epochSink = from.epochSecond() + from.nano();
            parsed++;
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return parsed;
        });
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(ITERATIONS * (1L + (window & 1)), windows.results()[window], "every input must be parsed");
    }

    // Relative witnesses on the same counter: the writer may allocate only the interval it returns,
    // and the general parser must allocate, or an exact zero above would be vacuous.
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int i = 0; i < ITERATIONS; i++) {
      intervalSink = writer.toPrimitiveInterval(from, to, 1, 1);
      instantSink = Instant.parse(INPUTS[i % INPUTS.length]);
      intervalSink = new Interval(true, i + 256L, i + 512L, false, 1024);
    }
    final long ownedStart = bean.getThreadAllocatedBytes(thread);
    for (int i = 0; i < ITERATIONS; i++) {
      intervalSink = new Interval(true, i + 256L, i + 512L, false, 1024);
    }
    final long ownedBytes = bean.getThreadAllocatedBytes(thread) - ownedStart;
    final long writerStart = bean.getThreadAllocatedBytes(thread);
    for (int i = 0; i < ITERATIONS; i++) {
      UtcTimestampParser.parseNullable(INPUTS[i % INPUTS.length], from);
      intervalSink = writer.toPrimitiveInterval(from, to, 1, 1);
    }
    final long writerBytes = bean.getThreadAllocatedBytes(thread) - writerStart;
    final long generalStart = bean.getThreadAllocatedBytes(thread);
    for (int i = 0; i < ITERATIONS; i++) {
      instantSink = Instant.parse(INPUTS[i % INPUTS.length]);
    }
    final long generalBytes = bean.getThreadAllocatedBytes(thread) - generalStart;

    assertEquals(Instant.parse(INPUTS[INPUTS.length - 1]).getEpochSecond(), from.epochSecond());
    assertEquals(123456789, from.nano());
    assertEquals(domain.point(Instant.parse(INPUTS[INPUTS.length - 1])), intervalSink.lo());
    assertTrue(ownedBytes >= ITERATIONS * 32L, "the retained interval result must escape and be counted");
    assertEquals(ownedBytes, writerBytes, "primitive writer mapping may allocate only its owned interval result");
    assertTrue(generalBytes >= ITERATIONS * 32L, "Instant.parse positive control must allocate");
    if (Boolean.getBoolean("sirix.workBudget.print")) {
      System.out.printf("valid-time allocation: writer=%d owned=%d general=%d iterations=%d%n", writerBytes, ownedBytes,
          generalBytes, ITERATIONS);
    }
  }
}
