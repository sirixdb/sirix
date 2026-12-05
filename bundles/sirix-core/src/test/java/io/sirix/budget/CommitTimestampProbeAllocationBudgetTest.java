package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.utils.CommitTimestamps;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Converting a probe instant into the stored epoch-microsecond unit of VER-201 happens once per
 * commit and once per open-by-time lookup, so it must not allocate. Measured as an exact-zero budget
 * on {@link ZeroAllocationBudget} (CONV-306). The reverse conversion is the domain positive control:
 * it must allocate, because it materializes an {@link Instant}, which keeps the zero bound above
 * from being vacuous. Converting through {@code Instant.toEpochMilli()} and back, as the millisecond
 * code path did, allocates on the reverse side in exactly the same way.
 */
@Isolated
final class CommitTimestampProbeAllocationBudgetTest {

  private static final int PROBES = 16_384;

  /**
   * Distinct probes, so the conversion cannot be constant-folded into a compile-time value and the
   * zero bound measures the real arithmetic.
   */
  private static final Instant[] PROBE_ROTATION = {Instant.parse("2026-11-21T12:34:56.123456789Z"),
      Instant.parse("1952-03-04T05:06:07.000123456Z"), Instant.EPOCH, Instant.parse("2026-11-21T12:34:56.000001Z")};

  /** Keeps the conversions from being optimized away without allocating itself. */
  private static volatile long sink;

  /** Forces the reverse conversion's result to escape, so it cannot be scalar-replaced. */
  private static volatile Instant instantSink = Instant.EPOCH;

  @Test
  void probeConversionAllocatesNothingWhileTheReverseConversionProvesTheMeasurementIsLive() throws Exception {
    final Windows windows =
        ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "instant to epoch-microsecond conversion",
            PROBES, 3, (operations, plantedObjects) -> {
              long converted = 0;
              for (int probe = 0; probe < operations; probe++) {
                sink ^= CommitTimestamps.toEpochMicros(PROBE_ROTATION[probe & 3]);
                converted++;
                if (probe < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return converted;
            });
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(PROBES * (1L + (window & 1)), windows.results()[window], "every probe of the window must convert");
    }

    // The domain control, on the same counter: the reverse conversion materializes an Instant.
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int probe = 0; probe < PROBES; probe++) {
      instantSink = CommitTimestamps.toInstant(sink | 1L);
    }
    final long before = bean.getThreadAllocatedBytes(thread);
    for (int probe = 0; probe < PROBES; probe++) {
      instantSink = CommitTimestamps.toInstant(sink | 1L);
    }
    final long reverseBytes = bean.getThreadAllocatedBytes(thread) - before;
    assertTrue(reverseBytes > 0,
        "the reverse conversion must allocate its Instant, otherwise the zero bound is vacuous");

    final long micros = CommitTimestamps.toEpochMicros(PROBE_ROTATION[0]);
    assertEquals(micros, CommitTimestamps.toEpochMicros(CommitTimestamps.toInstant(micros)),
        "the measured conversions must still be the correct ones");
  }
}
